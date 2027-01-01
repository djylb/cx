package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/djylb/timeshim"
)

func nodeWaitPoll(ctx context.Context, root string, req waitPollRequest, out io.Writer) error {
	cursor := req.Cursor
	var row *waitReport
	var rows *[]*waitReport
	var err error
	suggestions, err := waitJobSuggestions(ctx, root, req.Jobs)
	if err == nil && len(suggestions) > 0 {
		return json.NewEncoder(out).Encode(waitPollResponse{Suggestions: suggestions})
	}
	if err == nil {
		if cursor == nil {
			cursor, err = initialWaitBaseline(ctx, root, req.Session, req.FromStart)
		} else if err = validateWaitBaseline(cursor); err == nil {
			if req.All {
				var batch []*waitReport
				batch, err = pollWaitAll(ctx, root, req, cursor)
				rows = &batch
			} else if err = reofferSettledJobs(ctx, root, req.Jobs, cursor); err == nil {
				row, err = pollWaitAny(ctx, root, req, cursor)
			}
		}
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return errObserveTimeout
	}
	if err != nil {
		return err
	}
	data, err := json.Marshal(cursor)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(waitPollResponse{Row: row, Rows: rows, Cursor: data})
}

func waitJobSuggestions(ctx context.Context, root string, jobs []string) (map[string][]string, error) {
	missing := make(map[string][]string)
	for _, id := range jobs {
		dir, err := jobDir(root, id)
		if err != nil {
			return nil, err
		}
		if _, _, err = loadJobStatus(dir); errors.Is(err, os.ErrNotExist) {
			_, tag, _ := strings.Cut(id, "/")
			missing[tag] = append(missing[tag], id)
		} else if err != nil {
			return nil, err
		}
	}
	if len(missing) == 0 {
		return nil, nil
	}
	suggestions := make(map[string][]string)
	err := walkJobDirs(ctx, root, nil, func(dir, project, tag string) (bool, bool, error) {
		if len(missing[tag]) == 0 {
			return false, false, nil
		}
		if _, _, err := loadJobStatus(dir); errors.Is(err, os.ErrNotExist) {
			return false, false, nil
		} else if err != nil {
			return false, false, err
		}
		if project != "" {
			for _, id := range missing[tag] {
				if candidate := waitJobID(project, tag); candidate != id {
					suggestions[id] = append(suggestions[id], candidate)
				}
			}
		}
		return true, false, nil
	})
	return suggestions, err
}

func pollWaitAll(ctx context.Context, root string, req waitPollRequest, cursor map[string]waitCursor) ([]*waitReport, error) {
	tick := timeshim.NewTicker(timeshim.Or(contextClock(ctx)), time.Second)
	defer tick.Stop()
	for ctx.Err() == nil {
		rows, positions, ready, err := scanWaitAll(ctx, root, req, cursor)
		if err != nil {
			return nil, err
		}
		if ready {
			maps.Copy(cursor, positions)
			return rows, nil
		}
		select {
		case <-ctx.Done():
		case <-tick.C:
		}
	}
	return nil, ctx.Err()
}

func scanWaitAll(ctx context.Context, root string, req waitPollRequest, cursor map[string]waitCursor) ([]*waitReport, map[string]waitCursor, bool, error) {
	rows := make([]*waitReport, 0)
	positions := make(map[string]waitCursor)
	active := false
	err := walkJobDirs(ctx, root, req.Projects, func(dir, project, tag string) (bool, bool, error) {
		id := waitJobID(project, tag)
		if len(req.Jobs) > 0 && !slices.Contains(req.Jobs, id) {
			return false, false, nil
		}
		identity, s, at, err := captureJobIdentity(dir)
		if errors.Is(err, os.ErrNotExist) {
			return false, false, nil
		}
		if err != nil || req.Session != "" && s.Session != req.Session {
			return true, false, err
		}
		changed, err := projectJobStatus(ctx, dir, &s, identity)
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, errJobReplaced) {
			active = true
			return true, true, nil
		}
		if err != nil {
			return true, false, err
		}
		if !s.final {
			// A message accepted by say but not yet claimed starts the next turn.
			pending, pendingErr := pendingInboxMessages(dir)
			if pendingErr != nil {
				return true, false, pendingErr
			}
			if row := idleAgentWaitReport(s); row != nil && len(pending) == 0 {
				rows = append(rows, row)
				positions[id] = cursor[id]
				return true, false, nil
			}
			active = true
			return true, true, nil
		}
		if changed {
			if s, at, err = loadJobStatus(dir); err != nil {
				return true, false, err
			}
			if err = identity.check(dir, s); err != nil || !s.final {
				active = true
				return true, true, nil
			}
		}
		key := waitTerminalKey(s)
		row := terminalWaitReport(s, key)
		row.describeTerminal(ctx, identity, dir, s)
		rows = append(rows, row)
		next := cursor[id]
		if !sameDirectoryKey(next.DirKey, identity.key) {
			next = waitCursor{}
		}
		next.DirKey = identity.key
		// Agent turn and outbox events remain available to a later --any.
		if s.Engine == "cmd" {
			next.Finished, next.StateCursor = s.Finished, at.String()
		}
		next.Terminal, next.EventID = key, row.EventID
		positions[id] = next
		return true, false, nil
	})
	if err != nil || active {
		return nil, nil, false, err
	}
	for _, id := range req.Jobs {
		project, _, _ := strings.Cut(id, "/")
		if len(req.Projects) == 0 || slices.Contains(req.Projects, project) {
			if _, ok := positions[id]; !ok {
				return nil, nil, false, nil
			}
		}
	}
	return rows, positions, true, nil
}

// An agent job never ends on its own: it seals each turn and waits for the
// next instruction. For --all, a sealed idle turn is as settled as it gets.
func idleAgentWaitReport(s status) *waitReport {
	if s.Engine == "cmd" || s.State != "waiting" || s.Finished == 0 || !readyResult(s) {
		return nil
	}
	report := &waitReport{Project: s.Project, Job: s.Job, State: s.State, Finished: s.Finished, Turn: s.Finished,
		Outcome: s.CompletedStatus, Event: "idle"}
	report.EventID = waitEventID(s.RunID, report.Event, s.LastCompleted)
	report.Code, _ = outcomeResult(s.State, report.Outcome)
	return report
}
