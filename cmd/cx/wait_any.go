package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/djylb/timeshim"
)

type waitCursor struct {
	DirKey       string   `json:"dir_key"`
	EventID      string   `json:"event_id,omitempty"`
	StateCursor  string   `json:"state_cursor"`
	OutboxCursor string   `json:"outbox_cursor,omitempty"`
	Question     string   `json:"question,omitempty"`
	RunID        string   `json:"run_id,omitempty"`
	Terminal     string   `json:"terminal,omitempty"`
	Withdrawals  []uint64 `json:"withdrawals,omitempty"`

	// Notification acknowledgements can lag the state tail while a job is
	// busy. OutboxSeq belongs to the independent outbox stream.
	OutboxSeq       uint64 `json:"outbox_seq,omitempty"`
	Finished        int64  `json:"completed_turns"`
	QueueGeneration uint64 `json:"queue_generation,omitempty"`
}

type waitReport struct {
	ResetAt         *int64         `json:"reset_at"`
	Current         *waitJobStatus `json:"current,omitempty"`
	QuotaWarning    *quotaWarning  `json:"quota_warning,omitempty"`
	Host            string         `json:"host,omitempty"`
	Project         string         `json:"project"`
	Job             string         `json:"job"`
	State           string         `json:"status"`
	QueueReason     string         `json:"queue_reason,omitempty"`
	Outcome         string         `json:"outcome"`
	Reason          string         `json:"reason,omitempty"`
	Event           string         `json:"event"`
	EventID         string         `json:"event_id"`
	Next            string         `json:"next"`
	StatusCommand   string         `json:"status_command,omitempty"`
	OutboxType      string         `json:"outbox_type,omitempty"`
	OutboxSeq       uint64         `json:"outbox_seq,omitempty"`
	Generation      uint64         `json:"generation,omitempty"`
	Restarts        int            `json:"restarts,omitempty"`
	Finished        int64          `json:"completed_turns"`
	Turn            int64          `json:"turn"`
	InterruptedTurn int64          `json:"interrupted_turn,omitempty"`
	RecoverableTurn int64          `json:"recoverable_turn,omitempty"`
	ReportTurn      int64          `json:"report_turn,omitempty"`
	Code            int            `json:"code"`
	ExitCode        *int64         `json:"exit_code,omitempty"`
	RateLimited     bool           `json:"rate_limited"`
}

type waitJobStatus struct {
	State      string `json:"status"`
	Generation uint64 `json:"generation,omitempty"`
	Restarts   int    `json:"restarts,omitempty"`
	Finished   int64  `json:"completed_turns"`
}

type waitPollRequest struct {
	Cursor    map[string]waitCursor
	Session   string
	Projects  []string
	Jobs      []string
	Limit     time.Duration
	FromStart bool
	All       bool
	// SkipNotices keeps plain messages (type send) from ending the wait.
	SkipNotices bool
}

type waitPollResponse struct {
	Row         *waitReport
	Rows        *[]*waitReport      `json:"rows,omitempty"`
	Suggestions map[string][]string `json:"suggestions,omitempty"`
	Cursor      json.RawMessage
}

const (
	exitQueued = 13
	// Another wait holds the cursor, so this one observed nothing.
	exitCursorBusy = 14
)

// queueBlocked reports a queued job whose reason waits should report.
func queueBlocked(s status) bool {
	return s.State == "queued" && s.QueueReason != "" && s.QueueReason != cacheMaintenanceReason
}

type waitFloor struct {
	runID    string
	finished int64
	busy     bool
}

func decodeWaitBaseline(b []byte) (map[string]waitCursor, error) {
	baseline := make(map[string]waitCursor)
	if len(bytes.TrimSpace(b)) > 0 {
		if err := json.Unmarshal(b, &baseline); err != nil {
			return nil, fmt.Errorf("read wait baseline: %w", err)
		}
	}
	if baseline == nil {
		return nil, errors.New("wait baseline must be a JSON object")
	}
	return baseline, validateWaitBaseline(baseline)
}

func validateWaitBaseline(baseline map[string]waitCursor) error {
	for id, before := range baseline {
		// An empty state cursor means the job had no readable state log when the
		// baseline was taken; polling treats it as "no position" and resumes.
		if before.StateCursor == "" {
			continue
		}
		if _, err := parseCursor(before.StateCursor); err != nil {
			return fmt.Errorf("wait baseline for %s: %w", id, err)
		}
		if before.OutboxCursor != "" {
			if _, err := parseCursor(before.OutboxCursor); err != nil {
				return fmt.Errorf("wait outbox baseline for %s: %w", id, err)
			}
		}
	}
	return nil
}

func validateWaitProjects(projects []string) error {
	for _, p := range projects {
		if _, err := jobDir("", p+"/wait"); err != nil {
			return fmt.Errorf("invalid project %q", p)
		}
	}
	return nil
}

func validateWaitJob(id string) error {
	if !strings.Contains(id, "/") {
		return fmt.Errorf("expected PROJECT/JOB, got %q", id)
	}
	_, err := jobDir("", id)
	return err
}

func readWaitCursorFile(path string) ([]byte, error) {
	b, err := readSharedFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	return b, err
}

// Compare, deliver and advance under the same lock. A stale candidate must
// be selected again from the current cursor before it can be delivered.
func updateWaitCursor(ctx context.Context, path string, before, next []byte, output func() error) (current []byte, advanced bool, err error) {
	lock, err := lockUntil(ctx, path+".update")
	if err != nil {
		return nil, false, err
	}
	defer closeBestEffort(lock)
	current, err = readWaitCursorFile(path)
	if err != nil {
		return nil, false, fmt.Errorf("write wait baseline: %w", err)
	}
	if (current == nil) != (before == nil) || !bytes.Equal(current, before) {
		return current, false, nil
	}
	if err = ctx.Err(); err != nil {
		return nil, false, err
	}
	if output != nil {
		if err = output(); err != nil {
			return nil, false, err
		}
	}
	if err = atomicWrite(path, next); err != nil {
		return nil, false, fmt.Errorf("write wait baseline: %w", err)
	}
	return next, true, nil
}

// Serialize metadata publication, inspection and removal with the lock probe.
func registerWaitObserver(ctx context.Context, path, label, alternative string) (func(), error) {
	path, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	guard, err := lockUntil(ctx, path+".register")
	if err != nil {
		return nil, err
	}
	defer closeBestEffort(guard)

	observer, err := lockPath(path, os.O_CREATE)
	if err != nil {
		return nil, err
	}
	record := path + ".owner"
	if observer == nil {
		owner, readErr := readSharedFile(record)
		if readErr != nil {
			diagnosticf("cx wait: another process is waiting on %s (cannot read observer record: %v). It may belong to another agent in this session; %s.\n", label, readErr, alternative)
		} else if pid := waitObserverPID(string(owner)); pid > 0 && observerProcessExited(pid) {
			hint := "search for the lock file in Resource Monitor's Associated Handles"
			if runtime.GOOS != "windows" {
				hint = "run lsof -- " + shellQuote(path)
			}
			diagnosticf("cx wait: another process is waiting on %s. The recorded PID %d has exited, but another process still holds the lock at %q. To locate the holder, %s. You can also %s.\n", label, pid, path, hint, alternative)
		} else {
			diagnosticf("cx wait: another process is waiting on %s (%s). It may belong to another agent in this session; %s. Stop it only if you started it.\n", label, owner, alternative)
		}
		return nil, ctlExit(exitCursorBusy)
	}

	started := timeshim.Or(contextClock(ctx)).Now().UTC()
	owner := fmt.Appendf(nil, "PID %d, started %s", os.Getpid(), started.Format(time.RFC3339Nano))
	if err = atomicWrite(record, owner); err != nil {
		closeBestEffort(observer)
		return nil, fmt.Errorf("write wait observer for %s: %w", label, err)
	}
	return func() {
		cleanupGuard, cleanupErr := lockUntil(context.Background(), path+".register")
		if cleanupErr == nil {
			defer closeBestEffort(cleanupGuard)
			_ = os.Remove(record)
		}
		closeBestEffort(observer)
	}, nil
}

// withIdleWaitCursor runs update unless an observer holds the cursor. New
// observers wait for the registration guard, so update never makes one fail.
func withIdleWaitCursor(ctx context.Context, path string, update func() error) error {
	guard, err := lockUntil(ctx, path+".register")
	if err != nil {
		return err
	}
	defer closeBestEffort(guard)
	observer, err := lockPath(path, os.O_CREATE)
	if err != nil || observer == nil {
		return err
	}
	defer closeBestEffort(observer)
	return update()
}

// mergeWaitCursor applies the positions that changed from before to next. A
// position another waiter moved in the meantime is newer and stays.
func mergeWaitCursor(ctx context.Context, path string, before, next []byte) error {
	old, err := decodeWaitBaseline(before)
	if err != nil {
		return err
	}
	changed, err := decodeWaitBaseline(next)
	if err != nil {
		return err
	}
	for {
		current, readErr := readWaitCursorFile(path)
		if readErr != nil {
			return readErr
		}
		merged, decodeErr := decodeWaitBaseline(current)
		if decodeErr != nil {
			return decodeErr
		}
		for id, position := range changed {
			if reflect.DeepEqual(merged[id], old[id]) {
				merged[id] = position
			}
		}
		data, encodeErr := json.Marshal(merged)
		if encodeErr != nil {
			return encodeErr
		}
		if _, advanced, updateErr := updateWaitCursor(ctx, path, current, data, nil); updateErr != nil || advanced {
			return updateErr
		}
	}
}

func waitObserverPID(owner string) int {
	value, ok := strings.CutPrefix(owner, "PID ")
	if !ok {
		return 0
	}
	value, _, _ = strings.Cut(value, ",")
	pid, err := strconv.ParseInt(value, 10, 32)
	if err != nil {
		return 0
	}
	return int(pid)
}

func waitJobID(project, job string) string {
	if project != "" {
		return project + "/" + job
	}
	return job
}

func (r *waitReport) setNext(host string) {
	target := host + ":" + r.Project + "/" + r.Job
	if r.Event == "terminal" {
		r.StatusCommand = "cx status " + target
		r.Next = ""
		turn := r.RecoverableTurn
		if turn == 0 {
			turn = r.ReportTurn
		}
		if turn > 0 {
			r.Next = fmt.Sprintf("cx result %s --turn %d --refresh", target, turn)
		}
		return
	}
	if r.Turn > 0 {
		r.Next = fmt.Sprintf("cx result %s --turn %d", target, r.Turn)
	}
}

func initialWaitBaseline(ctx context.Context, root, session string, fromStart bool) (map[string]waitCursor, error) {
	for ctx.Err() == nil {
		baseline, err := seedWaitBaseline(ctx, root, session, fromStart)
		if !errors.Is(err, errJobReplaced) {
			return baseline, err
		}
		// A replacement during the scan invalidates the initial snapshot.
	}
	return nil, ctx.Err()
}

func seedWaitBaseline(ctx context.Context, root, session string, fromStart bool) (map[string]waitCursor, error) {
	baseline := make(map[string]waitCursor)
	err := walkJobDirs(ctx, root, nil, func(dir, project, job string) (bool, bool, error) {
		observer, err := openJobObservation(dir, stateCursor{}, "")
		if err != nil {
			return false, false, err
		}
		defer closeBestEffort(observer)
		s := observer.s
		if s.State == "" {
			return false, false, nil
		}
		if session != "" && s.Session != session {
			return true, false, nil
		}
		id := waitJobID(project, job)
		if fromStart {
			baseline[id] = waitCursor{DirKey: observer.identity.key, RunID: s.RunID, StateCursor: (stateCursor{}).String()}
			return true, false, nil
		}
		if err = observer.poll(ctx); errors.Is(err, os.ErrNotExist) {
			return false, false, nil
		} else if err != nil {
			return true, false, err
		}
		s = observer.s
		if session != "" && s.Session != session {
			return true, false, nil
		}
		cursor := waitCursor{DirKey: observer.identity.key, RunID: s.RunID, StateCursor: observer.cursor.String(), Finished: completedResultCount(s), QueueGeneration: s.QueueGeneration}
		if s.State == "waiting_input" {
			cursor.Question = questionKey(s)
		}
		if s.final {
			cursor.Terminal = waitTerminalKey(s)
		}
		if s.Engine != "cmd" {
			tail, tailErr := openOutboxTail(dir, stateCursor{})
			if tailErr != nil {
				return true, false, tailErr
			}
			defer closeBestEffort(tail)
			tailErr = readMailTail(tail, 0, func(m agentMail) error {
				if m.RunID != s.RunID {
					return errJobReplaced
				}
				cursor.OutboxSeq = m.Seq
				return nil
			})
			if errors.Is(tailErr, errJobReplaced) {
				return true, false, nil
			}
			if tailErr != nil && (!s.final || !errors.Is(tailErr, errLogDamage)) {
				return true, false, tailErr
			}
			cursor.OutboxCursor = tail.Cursor().String()
		}
		if err = observer.identity.checkDir(dir); err != nil {
			return true, false, err
		}
		baseline[id] = cursor
		return true, false, nil
	})
	return baseline, err
}

// reofferSettledJobs makes named jobs eligible again when the baseline skipped
// their latest result without ever delivering an event for them. Such a job
// makes no progress on its own, so waiting for a newer event would never end.
func reofferSettledJobs(ctx context.Context, root string, jobs []string, baseline map[string]waitCursor) error {
	for _, id := range jobs {
		before, ok := baseline[id]
		if !ok || before.EventID != "" {
			continue
		}
		dir, err := jobDir(root, id)
		if err != nil {
			return err
		}
		identity, s, _, err := captureJobIdentity(dir)
		if err == nil {
			_, err = projectJobStatus(ctx, dir, &s, identity)
		}
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, errJobReplaced) {
			continue // The regular observation follows the replacement.
		}
		if err != nil {
			return err
		}
		if !s.final {
			// A message accepted by say but not yet claimed starts the next turn.
			pending, pendingErr := pendingInboxMessages(dir)
			if pendingErr != nil {
				return pendingErr
			}
			if len(pending) > 0 || s.State != "waiting_input" && idleAgentWaitReport(s) == nil {
				continue
			}
		}
		if s.final && before.Terminal == waitTerminalKey(s) {
			before.Terminal = ""
		}
		if s.State == "waiting_input" && before.Question == questionKey(s) {
			before.Question = ""
		}
		betweenTurns := s.final || s.State != "waiting_input" || s.InputKind == "next_turn"
		if finished := completedResultCount(s); s.Engine != "cmd" && betweenTurns && finished > 0 && before.Finished >= finished {
			before.Finished = finished - 1
		}
		baseline[id] = before
	}
	return nil
}

func waitAny(ctx context.Context, root string, projects []string, session, sinceFile string, fromStart bool, out io.Writer) (err error) {
	defer func() {
		if errors.Is(err, context.DeadlineExceeded) && errors.Is(ctx.Err(), context.DeadlineExceeded) {
			err = errObserveTimeout
		}
	}()
	if sinceFile != "" {
		release, lockErr := registerWaitObserver(ctx, sinceFile+".lock", fmt.Sprintf("cursor file %q", sinceFile),
			"use --since-file PATH for an independent cursor")
		if lockErr != nil {
			return lockErr
		}
		defer release()
	}
	emit := func(row *waitReport) error {
		row.setNext("local")
		return json.NewEncoder(out).Encode(row)
	}
	baseline, saved, err := loadWaitBaseline(ctx, root, session, sinceFile, fromStart)
	if err != nil {
		return err
	}
	tick := timeshim.NewTicker(timeshim.Or(contextClock(ctx)), time.Second)
	defer tick.Stop()
	for {
		report, err := selectWaitAny(ctx, root, waitPollRequest{Projects: projects, Session: session}, baseline, tick.C, emit)
		if err != nil {
			return err
		}
		if sinceFile != "" {
			next, marshalErr := json.Marshal(baseline)
			if marshalErr != nil {
				return marshalErr
			}
			var advanced bool
			_, advanced, err = updateWaitCursor(ctx, sinceFile, saved, next, func() error { return emit(report) })
			if err != nil {
				return err
			}
			if !advanced {
				baseline, saved, err = loadWaitBaseline(ctx, root, session, sinceFile, fromStart)
				if err != nil {
					return err
				}
				continue
			}
		} else if baseline != nil {
			if err = emit(report); err != nil {
				return err
			}
		}
		switch report.Code {
		case 6:
			return errQuestion
		case exitQueued:
			return ctlExit(exitQueued)
		}
		return nil
	}
}

func loadWaitBaseline(ctx context.Context, root, session, sinceFile string, fromStart bool) (map[string]waitCursor, []byte, error) {
	var saved []byte
	if sinceFile != "" {
		var err error
		saved, err = readWaitCursorFile(sinceFile)
		if err != nil {
			return nil, nil, fmt.Errorf("read wait baseline: %w", err)
		}
	}
	if saved == nil && (sinceFile != "" || fromStart) {
		baseline, err := initialWaitBaseline(ctx, root, session, fromStart)
		if err != nil || sinceFile == "" {
			return baseline, nil, err
		}
		b, err := json.Marshal(baseline)
		if err != nil {
			return nil, nil, err
		}
		saved, _, err = updateWaitCursor(ctx, sinceFile, nil, b, nil)
		if err != nil {
			return nil, nil, err
		}
	}
	if saved == nil {
		return nil, nil, nil
	}
	baseline, err := decodeWaitBaseline(saved)
	return baseline, saved, err
}

func pollWaitAny(ctx context.Context, root string, req waitPollRequest, baseline map[string]waitCursor) (*waitReport, error) {
	tick := timeshim.NewTicker(timeshim.Or(contextClock(ctx)), time.Second)
	defer tick.Stop()
	return selectWaitAny(ctx, root, req, baseline, tick.C, nil)
}

func selectWaitAny(ctx context.Context, root string, req waitPollRequest, baseline map[string]waitCursor, ticks <-chan time.Time, output func(*waitReport) error) (*waitReport, error) {
	// A floor belongs to this observation call. A job that loses the race
	// to another result must retain its original persisted cursor.
	type observedJob struct {
		*jobStateObserver
		mail         *stateTail
		key          string
		floor        waitFloor
		anchor       stateCursor
		seen         uint64
		mailType     string
		quotaWarning *quotaWarning
		outbox       uint64
		started      bool
	}
	jobs := make(map[string]*observedJob)
	defer func() {
		for _, job := range jobs {
			closeBestEffort(job.jobStateObserver)
			closeBestEffort(job.mail)
		}
	}()
	for scan := uint64(1); ctx.Err() == nil; scan++ {
		var result *waitReport
		err := walkJobDirs(ctx, root, req.Projects, func(dir, p, j string) (bool, bool, error) {
			id := waitJobID(p, j)
			if len(req.Jobs) > 0 && !slices.Contains(req.Jobs, id) {
				return false, false, nil
			}
			key, err := jobDirectoryKey(dir)
			if errors.Is(err, os.ErrNotExist) {
				return false, false, nil
			}
			if err != nil {
				return false, false, err
			}
			before := baseline[id]
			if !sameDirectoryKey(before.DirKey, key) {
				before = waitCursor{}
			}
			before.DirKey = key
			job := jobs[dir]
			if job != nil && key != job.key {
				closeBestEffort(job.jobStateObserver)
				closeBestEffort(job.mail)
				delete(jobs, dir)
				job = nil
			}
			if job == nil {
				var from *stateCursor
				if before.StateCursor != "" {
					cursor, parseErr := parseCursor(before.StateCursor)
					if parseErr != nil {
						return false, false, parseErr
					}
					from = &cursor
				}
				observer, openErr := openJobObservationFrom(dir, from, before.RunID)
				if openErr != nil {
					return false, false, openErr
				}
				if observer.identity.key != key {
					closeBestEffort(observer)
					return false, false, nil
				}
				if baseline != nil {
					// Snapshots after a seed can still carry earlier completions.
					finished := max(completedResultCount(observer.s), before.Finished)
					if !replacedRun(before.RunID, observer.s.RunID) && from != nil && *from == observer.tail.Cursor() {
						finished = before.Finished
						observer.watchWithdrawals = true
						observer.deliveredWithdrawals = before.Withdrawals
					}
					observer.floor = &status{RunID: observer.s.RunID, Finished: finished}
				}
				job = &observedJob{jobStateObserver: observer, key: key, anchor: observer.tail.Cursor()}
				jobs[dir] = job
			}
			job.seen = scan
			if readErr := job.read(); readErr != nil {
				return false, false, readErr
			}
			if job.s.State == "" {
				return false, false, nil
			}
			if len(req.Projects) > 0 && p == "" || req.Session != "" && job.s.Session != req.Session {
				return true, false, nil
			}
			if projectErr := job.project(ctx); errors.Is(projectErr, os.ErrNotExist) {
				return false, false, nil
			} else if projectErr != nil {
				return true, false, projectErr
			}
			s := job.s
			if !job.started || replacedRun(job.floor.runID, s.RunID) {
				busy, startErr := waitStart(job.jobStateObserver)
				if errors.Is(startErr, os.ErrNotExist) {
					return false, false, nil
				}
				if startErr != nil {
					return true, false, startErr
				}
				s = job.s
				job.floor = waitFloor{s.RunID, completedResultCount(s), busy}
				job.started = true
				job.outbox = 0
				var from stateCursor
				if before.RunID == s.RunID && before.OutboxCursor != "" {
					var cursorErr error
					from, cursorErr = parseCursor(before.OutboxCursor)
					if cursorErr != nil {
						return true, false, cursorErr
					}
				}
				if s.Engine != "cmd" {
					// Receipts can be on disk before their outbox event: replay
					// by stable ID before tailing, as cx outbox does.
					if replayErr := replayOutboxTurnEvents(ctx, dir); replayErr != nil {
						if ctxErr := ctx.Err(); ctxErr != nil {
							return true, false, ctxErr
						}
						diagnosticf("cx: supplement outbox: %v\n", replayErr)
					}
					closeBestEffort(job.mail)
					var tailErr error
					job.mail, tailErr = openOutboxTail(dir, from)
					if tailErr != nil {
						return true, false, tailErr
					}
				}
			}
			if replacedRun(before.RunID, s.RunID) {
				// Mail, queue and input acknowledgements belong to the run.
				// Completion and terminal acknowledgements belong to the job.
				before = waitCursor{DirKey: key, Finished: before.Finished, Terminal: before.Terminal, EventID: before.EventID}
			}
			job.outbox = max(job.outbox, before.OutboxSeq)
			if job.mail != nil {
				err = readMailTail(job.mail, job.outbox, func(m agentMail) error {
					if m.RunID != s.RunID {
						return errJobReplaced
					}
					if m.Type != contextWarningMail && (!req.SkipNotices || m.Type != "send") {
						job.outbox, job.mailType, job.quotaWarning = m.Seq, m.Type, m.QuotaWarning
					}
					return nil
				})
				if err != nil {
					if !s.final || !errors.Is(err, errLogDamage) {
						return true, false, err
					}
					// A published job-level failure remains observable even when
					// the damaged mailbox cannot establish an outbox event.
					job.outbox = before.OutboxSeq
				}
			}
			if err := job.identity.checkDir(dir); err != nil {
				return true, false, err
			}
			for {
				report, next := waitEvent(s, before, job.anchor, job.cursor, job.outbox, job.floor, job.withdrawal, job.selected)
				if report == nil {
					return true, false, nil
				}
				switch report.Event {
				case "terminal":
					report.describeTerminal(ctx, job.identity, dir, s)
				case "outbox":
					report.OutboxType, report.QuotaWarning = job.mailType, job.quotaWarning
				}
				if baseline != nil {
					if report.Event == "outbox" {
						next.OutboxCursor = job.mail.Cursor().String()
					}
					baseline[id] = next
				} else if output != nil {
					if report.Event == "queue" || report.Event == "question" || report.Event == "outbox" {
						fresh, err := deliverNotice(ctx, dir, job.identity, report.EventID, true, func() error { return output(report) })
						if err != nil {
							return true, false, err
						}
						if !fresh {
							before = next
							if report.Event == "question" && s.InputKind == "next_turn" {
								// The report asking for input already represents this turn for
								// consumers without a separate completion cursor.
								before.Finished = max(before.Finished, s.Finished)
							}
							continue
						}
					} else if err := output(report); err != nil {
						return true, false, err
					}
				}
				result = report
				return true, true, nil
			}
		})
		if err != nil {
			if ctx.Err() == nil {
				return nil, err
			}
			break
		}
		if result != nil {
			return result, nil
		}
		for dir, job := range jobs {
			if job.seen != scan {
				closeBestEffort(job.jobStateObserver)
				closeBestEffort(job.mail)
				delete(jobs, dir)
			}
		}
		select {
		case <-ctx.Done():
		case <-ticks:
		}
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return nil, errObserveTimeout
	}
	return nil, ctx.Err()
}

func waitEvent(s status, before waitCursor, anchor, cursor stateCursor, outbox uint64, floor waitFloor, withdrawal *inboxAck, selected *turnCompletion) (*waitReport, waitCursor) {
	next := before
	next.RunID = s.RunID
	next.StateCursor = anchor.String()
	report := &waitReport{Project: s.Project, Job: s.Job, State: s.State, Finished: s.Finished}
	switch {
	case withdrawal != nil:
		next.Withdrawals = append(next.Withdrawals, withdrawal.Seq)
		report.Event = "withdrawal"
		report.State = "withdrawn"
		report.EventID = waitEventID(s.RunID, report.Event, withdrawal.ID)
		report.Code, report.Outcome, report.Finished = 1, "interrupted", before.Finished
		return report, next
	case queueBlocked(s) && s.QueueGeneration != before.QueueGeneration:
		next.QueueGeneration = s.QueueGeneration
		report.Event = "queue"
		report.EventID = queueEventID(s)
		report.Code, report.QueueReason = exitQueued, s.QueueReason
		return report, next
	}
	blocked := floor.busy && completedResultCount(s) <= floor.finished
	if s.State == "waiting_input" && (!blocked || s.InputKind != "next_turn") {
		key := questionKey(s)
		if key != before.Question {
			next.Question = key
			report.Event, report.EventID, report.Code = "question", key, 6
			if s.InputKind == "next_turn" && s.LastCompleted != "" {
				report.Turn = s.Finished
			}
			return report, next
		}
	}
	if s.Engine == "cmd" {
		// The command's completion and process exit are one terminal event.
		selected = nil
	} else if selected == nil && !blocked && s.Finished > before.Finished && (s.LastCompleted != "" || s.Engine == "") {
		completion := completedTurn(s)
		selected = &completion
	}
	if selected != nil {
		next.Finished = selected.Number
		if selected.Number == s.Finished {
			next.StateCursor = cursor.String()
		}
		report.Event = "completion"
		if s.State == "queued" || s.final {
			report.State = "completed"
		}
		report.EventID = waitEventID(s.RunID, report.Event, fmt.Sprintf("%d/%s", selected.Number, selected.TurnID))
		report.Finished, report.Outcome = selected.Number, selected.Outcome
		report.Turn, report.RateLimited = selected.Number, selected.RateLimited
		if report.RateLimited {
			report.ResetAt = selected.ResetAt
		}
		report.Code, _ = outcomeResult("", selected.Outcome)
		return report, next
	}
	if s.final {
		key := waitTerminalKey(s)
		// Closing after the already observed turns carries no new result.
		quietClose := s.Engine != "cmd" && s.State == "done" && s.Finished > 0 && s.Finished <= max(before.Finished, floor.finished)
		if key != before.Terminal && !quietClose {
			next.Terminal = key
			next.StateCursor = cursor.String()
			report = terminalWaitReport(s, key)
			if s.Engine == "cmd" {
				next.Finished = s.Finished
			}
			return report, next
		}
	}
	if outbox > before.OutboxSeq {
		next.OutboxSeq = outbox
		report.Event = "outbox"
		if s.State == "queued" {
			report.State = "outbox"
		}
		report.EventID = waitEventID(s.RunID, report.Event, strconv.FormatUint(outbox, 10))
		report.OutboxSeq = outbox
		return report, next
	}
	return nil, before
}

func terminalWaitReport(s status, key string) *waitReport {
	report := &waitReport{Project: s.Project, Job: s.Job, State: s.State, Finished: s.Finished, Event: "terminal"}
	report.EventID = waitEventID(s.RunID, report.Event, key)
	if s.Engine == "cmd" {
		report.Outcome, report.ExitCode = s.CompletedStatus, s.ExitCode
		if s.LastCompleted != "" {
			report.Turn = s.Finished
		}
	}
	report.Code, _ = outcomeResult(s.State, report.Outcome)
	return report
}

// interruptedTurn identifies a started agent turn left unfinished when the job ended.
func interruptedTurn(s status) int64 {
	if isTerminal(s.State) && s.Engine != "cmd" && s.Thread != "" && s.Turn != "" && s.Turn != s.LastCompleted &&
		(s.TurnStatus == "inProgress" || s.TurnStatus == "interrupted") && !slices.Contains(s.CompactTurns, s.Turn) {
		return s.Finished + 1
	}
	return 0
}

func (r *waitReport) describeTerminal(ctx context.Context, identity jobIdentity, dir string, ended status) {
	r.Generation, r.Restarts = ended.Generation, ended.Restarts
	r.InterruptedTurn = interruptedTurn(ended)
	// Keep the terminal snapshot and cursor fixed. A restart may already have
	// published a new snapshot while the node was preparing this event.
	current, _, err := loadJobStatus(dir)
	if err != nil || identity.check(dir, current) != nil {
		return
	}
	if current.Generation > ended.Generation || current.Restarts > ended.Restarts {
		r.Current = &waitJobStatus{State: current.State, Generation: current.Generation, Restarts: current.Restarts, Finished: current.Finished}
	}
	work, err := workDir(dir, current)
	if err != nil {
		return
	}
	var sealedTurn, reportTurn int64
	for _, turn := range [...]observedResult{
		{Number: r.InterruptedTurn, TurnID: ended.Turn},
		{Number: ended.Finished, TurnID: ended.LastCompleted},
	} {
		if turn.Number <= 0 || turn.Number > current.Finished || turn.TurnID == "" {
			continue
		}
		sealed := filepath.Join(work, "result", fmt.Sprintf("turn-%d", turn.Number))
		if err := validateResultTurn(sealed, turn); err == nil {
			if checkResultReport(filepath.Join(sealed, "last.md")) == nil {
				sealedTurn = turn.Number
				break
			}
		} else if os.IsNotExist(err) && turn.Number == current.Finished && turn.TurnID == current.LastCompleted && canSealResult(current) {
			// A published report permits a collection attempt. Sealing can
			// still fail while collecting the worktree and other artifacts.
			if report, err := readTurnReport(ctx, dir, turn.TurnID); err == nil && report != nil {
				reportTurn = turn.Number
			}
		}
	}
	if identity.checkDir(dir) == nil {
		r.RecoverableTurn, r.ReportTurn = sealedTurn, reportTurn
	}
}

func waitTerminalKey(s status) string {
	return fmt.Sprintf("%s/%d", s.State, s.Restarts)
}

func replacedRun(before, now string) bool {
	return before != "" && now != "" && before != now
}

var errQuestion = errors.New("waiting for input")

func questionKey(s status) string {
	var key strings.Builder
	key.WriteString(s.RunID + "/" + s.InputKind + "/" + s.LastCompleted)
	if s.InputKind == "server_request" || s.InputKind == agentAsk {
		for _, a := range s.Approvals {
			if inputMethod(a.Method) {
				_, _ = fmt.Fprintf(&key, "/%d/%s/%d", a.Generation, a.ID, a.Requested.UnixNano())
				break
			}
		}
	}
	return fmt.Sprintf("%x", sha256.Sum256([]byte(key.String())))
}
func waitEventID(runID, kind, identity string) string {
	return fmt.Sprintf("%x", sha256.Sum256(fmt.Appendf(nil, "%q/%q/%q", runID, kind, identity)))
}

func queueEventID(s status) string {
	return waitEventID(s.RunID, "queue", strconv.FormatUint(s.QueueGeneration, 10))
}

func confirmWaitNotice(ctx context.Context, dir string, identity jobIdentity, eventID string) error {
	if _, err := hex.DecodeString(eventID); len(eventID) != sha256.Size*2 || err != nil {
		return errors.New("invalid wait event identity")
	}
	_, err := deliverNotice(ctx, dir, identity, eventID, true, func() error { return nil })
	return err
}

// Serialize emitters outside the job directory. A failed output leaves the
// notification available. Check identity under the inbox lock before looking
// at the marker and before writing it, since detach takes that same lock.
func deliverNotice(ctx context.Context, dir string, identity jobIdentity, eventID string, acknowledge bool, output func() error) (bool, error) {
	guard, err := lockUntil(ctx, mailboxLockPath(dir, "notices"))
	if err != nil {
		return false, err
	}
	defer closeBestEffort(guard)
	folder := filepath.Join(dir, ".notices")
	path := filepath.Join(folder, eventID)
	underInbox := func(fn func() error) error {
		inbox, lockErr := lockMailbox(ctx, mailboxLockPath(dir, "inbox"))
		if lockErr != nil {
			return lockErr
		}
		defer closeBestEffort(inbox)
		s, _, statusErr := loadJobStatus(dir)
		if statusErr != nil {
			return statusErr
		}
		if identityErr := identity.check(dir, s); identityErr != nil {
			return identityErr
		}
		return fn()
	}
	var exists bool
	err = underInbox(func() error {
		_, statErr := os.Lstat(path)
		exists = statErr == nil
		if os.IsNotExist(statErr) {
			return nil
		}
		return statErr
	})
	if err != nil || exists {
		return false, err
	}
	if outputErr := output(); outputErr != nil {
		return false, outputErr
	}
	if !acknowledge {
		return true, nil
	}
	err = underInbox(func() error {
		if mkdirErr := os.Mkdir(folder, 0700); mkdirErr != nil && !os.IsExist(mkdirErr) {
			return mkdirErr
		}
		if writeErr := writeJobBytes(path, nil); writeErr != nil {
			return writeErr
		}
		return syncJobTree(folder, dir)
	})
	return true, err
}
