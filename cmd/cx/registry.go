package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var errDuplicate = errors.New("duplicate submission")

const nodeStateFormat = 1
const nodeStateFormatFile = ".state-format"

var errStateFormat = errors.New("unsupported node state format; select a separate state root")

func checkNodeStateFormat(root string) (bool, error) {
	var version int
	path := filepath.Join(root, nodeStateFormatFile)
	if err := readJSON(path, &version); os.IsNotExist(err) {
		return false, nil
	} else if err != nil {
		return false, fmt.Errorf("%w: %s: %w", errStateFormat, path, err)
	}
	if version != nodeStateFormat {
		return false, fmt.Errorf("%w: %s has version %d", errStateFormat, path, version)
	}
	return true, nil
}

// An unmarked root may already hold host settings and non-job data. Inspect
// only immediate entries. Job names and old job records cannot identify a format.
func checkUnmarkedStateRoot(root string) error {
	entries, err := os.ReadDir(root)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	var configured map[string]bool
	for _, entry := range entries {
		name := stateEntryName(entry.Name())
		switch name {
		case nodeStateFormatFile:
			_, err := checkNodeStateFormat(root)
			return err
		case hostConfigName, ".host-config.lock", ".admit", "cache", "snapshot", "repos", "tmp":
			continue
		}
		// These private temporaries can be visible during host configuration
		// publication and doctor write probes.
		if entry.Type().IsRegular() && (strings.HasPrefix(name, ".write-") || strings.HasPrefix(name, ".cx-probe-")) {
			continue
		}
		if configured == nil {
			configured = configuredStateEntries(root)
		}
		if configured[name] {
			continue
		}
		// A concurrent first submission may have published the marker and
		// started staging after our first marker read.
		if known, err := checkNodeStateFormat(root); known || err != nil {
			return err
		}
		return fmt.Errorf("%w: unmarked root %s contains %q", errStateFormat, root, entry.Name())
	}
	return nil
}

func stateEntryName(name string) string {
	if runtime.GOOS == "windows" {
		return strings.ToLower(name)
	}
	return name
}

func configuredStateEntries(root string) map[string]bool {
	entries := map[string]bool{}
	host, err := readHostConfig(root)
	if err != nil {
		return entries
	}
	add := func(path string) {
		if !filepath.IsAbs(path) {
			path = filepath.Join(root, path)
		}
		relative, err := filepath.Rel(root, path)
		if err != nil || relative == "." || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
			return
		}
		top, _, _ := strings.Cut(relative, string(filepath.Separator))
		entries[stateEntryName(top)] = true
	}
	if store := os.Getenv("CX_SNAPSHOT_STORE"); store != "" {
		if path, absErr := filepath.Abs(store); absErr == nil {
			add(path)
		}
	}
	add(host.EnvFile)
	for _, profile := range host.Profiles {
		add(profile.EnvFile)
		for _, home := range profile.EngineHomes {
			add(home)
		}
	}
	return entries
}

func inspectNodeStateRoot(root string) error {
	if known, err := checkNodeStateFormat(root); known || err != nil {
		return err
	}
	return checkUnmarkedStateRoot(root)
}

func ensureNodeStateFormat(ctx context.Context, root string) error {
	if known, err := checkNodeStateFormat(root); known || err != nil {
		return err
	}
	if err := checkUnmarkedStateRoot(root); err != nil {
		return err
	}
	guard, err := registryLock(ctx, root)
	if err != nil {
		return err
	}
	defer closeBestEffort(guard)
	if known, err := checkNodeStateFormat(root); known || err != nil {
		return err
	}
	if err := checkUnmarkedStateRoot(root); err != nil {
		return err
	}
	data := fmt.Appendf(nil, "%d\n", nodeStateFormat)
	return publishImmutableFrom(filepath.Join(root, nodeStateFormatFile), data, root, filepath.Dir(guard.Name()))
}

type receipt struct {
	Project string `json:"project"`
	Job     string `json:"job"`
	RunID   string `json:"run_id"`
}

func dedupReceipt(root, key string) (string, receipt, error) {
	var ref receipt
	dir, err := jobPath(filepath.Join(root, ".dedup"), key)
	if err != nil {
		return "", ref, err
	}
	record, _, err := latestStateKind(dir, "claim")
	if err == nil && record.Seq != 0 {
		err = json.Unmarshal(record.Value, &ref)
	}
	return dir, ref, err
}

// The registry lock serializes claim publication and archive creation.
func claimKey(root string, c config, s status) error {
	dir, old, err := dedupReceipt(root, c.DedupKey)
	if err != nil {
		return err
	}
	if old.RunID != "" {
		current, _, statusErr := loadJobStatus(filepath.Join(root, old.Project, old.Job))
		if statusErr != nil && !errors.Is(statusErr, errNotRegistered) {
			return statusErr
		}
		if current.RunID != old.RunID {
			current, statusErr = archivedDedupStatus(dir, old)
			if statusErr != nil {
				return statusErr
			}
		}
		if current.State != "" && (!current.final || (current.State == "done" && current.CompletedStatus == "completed")) {
			if outputErr := json.NewEncoder(os.Stdout).Encode(current.view(filepath.Join(root, old.Project, old.Job), time.Now().Unix())); outputErr != nil {
				return outputErr
			}
			return errDuplicate
		}
	}
	writer, err := openLogWriter(dir, true)
	if err != nil {
		return err
	}
	next := receipt{Project: s.Project, Job: s.Job, RunID: c.RunID}
	err = writer.Append("claim", next)
	if err == nil {
		err = writer.sync()
	}
	if retireErr := errors.Join(err, writer.Close()); retireErr != nil {
		return retireErr
	}
	if err := syncJobTree(dir, root); err != nil {
		return err
	}
	// The new claim supersedes every older claim once its segment is durable.
	if segments, err := logSegments(writer.dir); err == nil {
		for _, seg := range segments {
			if seg != writer.seg {
				removeJobSegment(segmentPath(writer.dir, seg))
			}
		}
	}
	return nil
}

func archivedDedupStatus(dir string, ref receipt) (status, error) {
	var s status
	archive := filepath.Join(dir, "final", ref.RunID)
	entries, err := os.ReadDir(archive)
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return s, err
	}
	for _, entrie := range slices.Backward(entries) {
		record, _, err := latestFileKind(filepath.Join(archive, entrie.Name()), "status")
		if err != nil {
			return s, err
		}
		if record.Final {
			err = decodeJobStatus(record, &s)
			return s, err
		}
	}
	return s, nil
}

// archiveAndDetachJob runs under the registry lock. It releases the owner
// handle before renaming the directory, while still holding the mailbox locks.
func archiveAndDetachJob(ctx context.Context, root, dir string, c config, s status, syncArchive func(string, string) error) error {
	owner, err := openJobOwner(ctx, dir, jobFileLockExisting)
	if err != nil {
		return err
	}
	if owner == nil {
		return errJobOwnerBusy
	}
	unlock, err := lockJobMailboxes(ctx, dir)
	if err != nil {
		return errors.Join(err, owner.Close())
	}
	defer unlock()
	if err := errors.Join(archiveReceipt(root, c, s, syncArchive), owner.Close()); err != nil {
		return err
	}
	return detachCleanJob(root, dir, s)
}

func archiveReceipt(root string, c config, s status, syncArchive func(string, string) error) error {
	if c.DedupKey == "" || s.State != "done" || s.CompletedStatus != "completed" {
		return nil
	}
	dir, ref, err := dedupReceipt(root, c.DedupKey)
	if err != nil || ref.RunID != s.RunID {
		return err
	}
	job := filepath.Join(root, s.Project, s.Job)
	record, cursor, err := latestState(job)
	if err != nil {
		return err
	}
	if !record.Final {
		return errors.New("cannot archive an unsealed job")
	}
	// Link the flushed segment before detaching the job. A matching live
	// run still takes precedence if clean fails after making the link.
	archive := filepath.Join(dir, "final", ref.RunID)
	if err = os.MkdirAll(archive, 0700); err != nil {
		return err
	}
	final := filepath.Join(archive, fmt.Sprintf("%020d.jsonl", cursor.Seq))
	err = os.Link(segmentPath(filepath.Join(job, "state"), cursor.Seg), final)
	if err != nil && !os.IsExist(err) {
		return err
	}
	return syncArchive(archive, root)
}

// The root may contain flat jobs and project directories. A top-level
// directory without a published job status may be a project.
func walkJobDirs(ctx context.Context, root string, projects []string, visit func(dir, project, job string) (registered, stop bool, err error)) error {
	var scan func(string, string) (bool, error)
	scan = func(dir, p string) (bool, error) {
		entries, err := os.ReadDir(dir)
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			if !entry.IsDir() || strings.HasPrefix(entry.Name(), ".") {
				continue
			}
			if p == "" && len(projects) > 0 && !slices.Contains(projects, entry.Name()) {
				continue
			}
			path := filepath.Join(dir, entry.Name())
			registered, stop, err := visit(path, p, entry.Name())
			if stop || err != nil {
				return stop, err
			}
			if p == "" && !registered {
				if stop, scanErr := scan(path, entry.Name()); stop || scanErr != nil {
					return stop, scanErr
				}
			}
		}
		return false, nil
	}
	_, err := scan(root, "")
	return err
}

func scanJobs(ctx context.Context, root, project, session string, visit func(status) (bool, error)) error {
	return scanSelectedJobs(ctx, root, project, session, nil, nil, visit)
}

// jobScanWorkers bounds concurrent job reads. A read mostly waits for the
// filesystem, and a node keeps thousands of finished jobs.
const jobScanWorkers = 16

// scanSelectedJobs visits only the named job IDs when jobs is non-empty, so a
// caller can refresh a few jobs without reading every job directory.
func scanSelectedJobs(ctx context.Context, root, project, session string, jobs []string, hidden *int, visit func(status) (bool, error)) error {
	return mapSelectedJobs(ctx, root, project, session, jobs, hidden,
		func(s status) (status, bool, error) { return s, true, nil }, visit)
}

// mapSelectedJobs reads jobs concurrently and visits the results in directory
// order. load runs on several goroutines; it reports whether to visit a job.
func mapSelectedJobs[T any](ctx context.Context, root, project, session string, jobs []string, hidden *int,
	load func(status) (T, bool, error), visit func(T) (bool, error)) error {
	type jobRow struct {
		value  T
		err    error
		ok     bool
		hidden bool
	}
	read := func(path string, id jobIdentity, s status) (row jobRow) {
		if session != "" && session != s.Session {
			row.hidden = true
			return row
		}
		if _, row.err = projectJobStatus(ctx, path, &s, id); row.err != nil {
			if errors.Is(row.err, os.ErrNotExist) {
				row.err = nil
			}
			return row
		}
		row.value, row.ok, row.err = load(s)
		return row
	}
	var pending []func() jobRow
	// flush visits the pending jobs and reports whether the visitor stopped.
	flush := func() (bool, error) {
		rows := make([]jobRow, len(pending))
		var next atomic.Int64
		var wg sync.WaitGroup
		for range min(jobScanWorkers, len(pending)) {
			wg.Go(func() {
				for i := next.Add(1) - 1; i < int64(len(pending)); i = next.Add(1) - 1 {
					rows[i] = pending[i]()
				}
			})
		}
		wg.Wait()
		pending = pending[:0]
		for _, row := range rows {
			if row.err != nil {
				return true, row.err
			}
			if row.hidden && hidden != nil {
				*hidden++
			}
			if row.ok {
				if stop, err := visit(row.value); stop || err != nil {
					return true, err
				}
			}
		}
		return false, nil
	}
	var projects []string
	if project != "" {
		projects = []string{project}
	}
	var stopped bool
	err := walkJobDirs(ctx, root, projects, func(path, p, name string) (bool, bool, error) {
		if len(jobs) > 0 {
			id := name
			if p != "" {
				id = p + "/" + name
			}
			selected := slices.Contains(jobs, id)
			if !selected && p == "" {
				selected = slices.ContainsFunc(jobs, func(job string) bool { return strings.HasPrefix(job, id+"/") })
			}
			if !selected {
				return true, false, nil
			}
		}
		if p == "" {
			// The walk needs to know now whether this is a job or a project.
			id, s, _, err := captureJobIdentity(path)
			if errors.Is(err, os.ErrNotExist) {
				return false, false, nil
			}
			if err != nil || project != "" {
				return true, false, err
			}
			pending = append(pending, func() jobRow { return read(path, id, s) })
		} else {
			pending = append(pending, func() jobRow {
				if err := ctx.Err(); err != nil {
					return jobRow{err: err}
				}
				id, s, _, err := captureJobIdentity(path)
				if errors.Is(err, os.ErrNotExist) {
					return jobRow{}
				}
				if err != nil {
					return jobRow{err: err}
				}
				return read(path, id, s)
			})
		}
		if len(pending) < 16*jobScanWorkers {
			return true, false, nil
		}
		var err error
		stopped, err = flush()
		return true, stopped, err
	})
	if err != nil || stopped {
		return err
	}
	_, err = flush()
	return err
}

func listJobs(ctx context.Context, root, project, session string, briefOnly bool) error {
	out := json.NewEncoder(os.Stdout)
	now := statusTime(ctx)
	return scanJobs(ctx, root, project, session, func(s status) (bool, error) {
		if briefOnly {
			return false, out.Encode(briefStatus(ctx, filepath.Join(root, s.Project, s.Job), s, now))
		}
		dir := filepath.Join(root, s.Project, s.Job)
		observeCloseSource(&s, dir)
		return false, out.Encode(struct {
			RateLimit rateLimitView `json:"rate_limit"`
			statusView
		}{RateLimit: s.rateLimitView(now), statusView: s.view(dir, now)})
	})
}

func briefStatus(ctx context.Context, dir string, s status, now int64) any {
	observeCloseSource(&s, dir)
	rate := s.rateLimitView(now)
	last := completedTurn(s)
	if last.Number == 0 || last.TurnID == "" {
		last.TurnID, last.Outcome = "", ""
	}
	return struct {
		CloseSource     *closeSource   `json:"close_source,omitempty"`
		LastEvent       time.Time      `json:"last_event_time"`
		RateLimit       rateLimitView  `json:"rate_limit"`
		Project         string         `json:"project"`
		Job             string         `json:"job"`
		Session         string         `json:"session"`
		Profile         string         `json:"profile,omitempty"`
		State           string         `json:"status"`
		QueueReason     string         `json:"queue_reason,omitempty"`
		Phase           string         `json:"phase"`
		Turn            string         `json:"turn_id"`
		LastCompleted   string         `json:"last_completed_turn_id,omitempty"`
		CompletedStatus string         `json:"last_completed_status,omitempty"`
		FailedCommand   *failedCommand `json:"failed_command"`
		PlanStep        string         `json:"plan_step"`
		changedFilesView
		Finished int64 `json:"completed_turns"`
	}{
		Project: s.Project, Job: s.Job, Session: s.Session, Profile: s.Profile, State: s.State, Phase: s.phase(ctx, dir, rate.RateLimited),
		Turn: s.Turn, Finished: s.Finished, LastEvent: s.LastEvent, LastCompleted: last.TurnID, CompletedStatus: last.Outcome,
		QueueReason: s.QueueReason, changedFilesView: s.changedFiles(dir),
		FailedCommand: s.FailedCommand, PlanStep: s.PlanStep, RateLimit: rate, CloseSource: s.CloseSource,
	}
}
