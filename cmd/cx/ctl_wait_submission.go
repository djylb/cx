package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/djylb/timeshim"
)

// How often a wait looks for failed submissions on this computer.
const submissionPollInterval = 5 * time.Second

type failedSubmission struct {
	submissionProgress
	written string // tells this failure from that of a later attempt
}

// submissionFailures finds submissions that failed before their host registered
// the job. Only the submitting computer records these.
type submissionFailures struct {
	settled map[string]failedSubmission // by path; read again only after a change
	hosts   []string
}

func (f *submissionFailures) scan(ctx context.Context) (map[string]failedSubmission, error) {
	failures := make(map[string]failedSubmission)
	for _, host := range f.hosts {
		root, err := submissionRoot(host)
		if err != nil {
			return nil, err
		}
		jobs, err := fs.Glob(os.DirFS(root), "*/*")
		if err != nil {
			return nil, err
		}
		for _, name := range jobs {
			path := filepath.Join(root, filepath.FromSlash(name), "submission.json")
			if err = ctx.Err(); err != nil {
				return nil, err
			}
			info, statErr := os.Stat(path)
			if errors.Is(statErr, fs.ErrNotExist) || errors.Is(statErr, syscall.ENOTDIR) {
				continue
			}
			if statErr != nil {
				return nil, statErr
			}
			written := strconv.FormatInt(info.ModTime().UnixNano(), 10)
			s, ok := f.settled[path]
			if !ok || s.written != written {
				progress, readErr := readSubmissionProgress(filepath.Dir(path))
				if os.IsNotExist(readErr) {
					continue
				}
				if readErr != nil {
					return nil, readErr
				}
				s = failedSubmission{submissionProgress: progress, written: written}
				if s.State != "submitting" && s.State != "submit_pending" {
					f.settled[path] = s
				}
			}
			// A run ID proves registration, so the host reports that job itself.
			if s.Host == host && s.RunID == "" && (s.State == "submit_failed" || s.State == "submit_unverified") {
				failures[host+":"+s.Project+"/"+s.Job] = s
			}
		}
	}
	return failures, nil
}

// submissionWaitPoll reports each failed submission once. Like a host, a new
// cursor starts after the failures that are already there.
func submissionWaitPoll(file string, f *submissionFailures, selected func(submissionProgress) bool, fromStart bool) func(context.Context) (waitDelivery, error) {
	return func(ctx context.Context) (waitDelivery, error) {
		before, err := readWaitCursorFile(file)
		if err != nil {
			return waitDelivery{}, err
		}
		failures, err := f.scan(ctx)
		if err != nil {
			return waitDelivery{}, err
		}
		reported := make(map[string]string)
		if before != nil {
			if err = json.Unmarshal(before, &reported); err != nil {
				return waitDelivery{}, fmt.Errorf("read submission cursor: %w", err)
			}
		}
		next := make(map[string]string)
		var found string
		for _, id := range slices.Sorted(maps.Keys(failures)) {
			s := failures[id]
			switch {
			case reported[id] == s.written || before == nil && !fromStart:
				next[id] = s.written
			case found == "" && selected(s.submissionProgress):
				found, next[id] = id, s.written
			}
		}
		cursor, err := json.Marshal(next)
		if err != nil {
			return waitDelivery{}, err
		}
		if found == "" {
			if before == nil {
				if _, _, err = updateWaitCursor(ctx, file, nil, cursor, nil); err != nil {
					return waitDelivery{}, err
				}
			}
			_ = timeshim.Sleep(ctx, timeshim.Or(contextClock(ctx)), submissionPollInterval)
			return waitDelivery{}, nil
		}
		s := failures[found]
		row := &waitReport{Host: s.Host, Project: s.Project, Job: s.Job, State: s.State, Outcome: "failed", Event: "submission",
			Reason: strings.TrimSpace(s.Reason), EventID: waitEventID(found, "submission", s.written), StatusCommand: "cx status " + found, Code: 8}
		return waitDelivery{row: row, before: before, cursor: cursor, code: row.Code}, nil
	}
}

func (o ctlOptions) submissionSource(hs endpoints, names []string, dir string) (*waitSource, error) {
	file := filepath.Join(dir, "submissions", "failed.json")
	if err := os.MkdirAll(filepath.Dir(file), 0700); err != nil {
		return nil, err
	}
	selected := func(s submissionProgress) bool {
		return slices.Contains(names, s.Host) && (o.session == "" || s.Session == o.session) &&
			(len(o.projects) == 0 || slices.Contains(o.projects, s.Project))
	}
	f := &submissionFailures{hosts: hs.names(), settled: make(map[string]failedSubmission)}
	return &waitSource{poll: submissionWaitPoll(file, f, selected, o.fromStart), file: file, label: "submissions"}, nil
}
