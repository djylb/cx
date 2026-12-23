package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

type pendingClose struct {
	DefaultTurn *string     `json:"default_turn_id,omitempty"`
	Turn        *string     `json:"turn_id,omitempty"`
	Job         string      `json:"job"`
	RunID       string      `json:"run_id"`
	ID          string      `json:"cmd_id"`
	JobSession  string      `json:"job_session,omitempty"`
	Source      closeSource `json:"close_source"`
	Anonymous   bool        `json:"anonymous,omitempty"`
}

func pendingClosePath(h endpoint, host string) (string, error) {
	root, err := submissionRoot(host)
	if err != nil {
		return "", err
	}
	state := h.State
	if h.SSH == "" && state == "" {
		state, err = stateRoot()
		if err != nil {
			return "", err
		}
	}
	return filepath.Join(root, "close-"+snapSum([]byte(observationKey(h.SSH, state)))+".json"), nil
}

func readPendingCloses(path string) (map[string]pendingClose, error) {
	requests := map[string]pendingClose{}
	err := readJSON(path, &requests)
	if errors.Is(err, os.ErrNotExist) {
		err = nil
	}
	if err == nil && requests == nil {
		err = errors.New("expected a pending close queue object")
	}
	return requests, err
}

func updatePendingCloses(ctx context.Context, path string, update func(map[string]pendingClose) bool) error {
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	lock, err := lockUntil(ctx, path+".lock")
	if err != nil {
		return err
	}
	defer closeBestEffort(lock)
	requests, err := readPendingCloses(path)
	if err != nil {
		return err
	}
	if !update(requests) {
		return nil
	}
	if len(requests) == 0 {
		if err := os.Remove(path); err != nil {
			return err
		}
		return syncJobDir(filepath.Dir(path))
	}
	return writeJSON(path, requests)
}

func loadPendingCloses(h endpoint, host string) (string, map[string]pendingClose) {
	path, err := pendingClosePath(h, host)
	if err == nil {
		var requests map[string]pendingClose
		requests, err = readPendingCloses(path)
		if err == nil {
			return path, requests
		}
	}
	diagnosticf("cx: %s pending close queue: %v\n", host, err)
	return "", nil
}

func (p pendingClose) key() string {
	return observationKey(p.Job, p.ID)
}

func oldestPendingClose(requests map[string]pendingClose, job, run string) pendingClose {
	var first pendingClose
	for _, p := range requests {
		if p.Job == job && (run == "" || p.RunID == run) && (first.ID == "" || p.Source.At < first.Source.At) {
			first = p
		}
	}
	return first
}

func pendingCloseText(since string) string {
	return "pending close since " + since
}

func (p pendingClose) send(ctx context.Context, h endpoint, timeout time.Duration) (reply, error) {
	source, err := json.Marshal(p.Source)
	if err != nil {
		return reply{}, err
	}
	args := []string{"control-action", "close", p.Job, "--close-source=" + string(source), "--cmd-id=" + p.ID,
		"--expect-run=" + p.RunID, "--json=true", "--timeout=" + timeout.String()}
	if p.Turn != nil {
		args = append(args, "--turn-id="+*p.Turn)
	}
	if p.DefaultTurn != nil {
		args = append(args, "--default-turn-id="+*p.DefaultTurn)
	}
	if p.Anonymous {
		args = append(args, "--recheck-shared")
	}
	return h.invokeWithOptions(ctx, max(controlCallIdle, timeout+15*time.Second), invocationOptions{}, args...)
}

func closeNodeUnavailable(r reply) bool {
	return r.code == 9 || r.code == missingNodeBinary
}

func (p pendingClose) acknowledged(r reply) bool {
	var receipt closeView
	return json.Unmarshal(r.data, &receipt) == nil && receipt.ID == p.ID && receipt.RunID == p.RunID
}

func ctlClose(ctx context.Context, h endpoint, host, job string, args []string) error {
	f := cliFlags("close")
	id := f.String("cmd-id", os.Getenv("CXRUN_CMD_ID"), "")
	run := f.String("run-id", "", "")
	reason := f.String("reason", "", "")
	asJSON := f.Bool("json", false, "")
	timeout := f.Duration("timeout", 0, "")
	force := f.Bool("force", false, "")
	var turn *string
	f.Func("turn-id", "", func(v string) error { turn = &v; return nil })
	if err := f.Parse(args); err != nil {
		return ctlUsage("close", err)
	}
	if f.NArg() != 0 {
		return ctlUsage("close", errors.New("unexpected control arguments"))
	}
	if err := validateCloseObservation(*timeout); err != nil {
		return ctlUsage("close", err)
	}
	var defaultTurn *string
	if turn == nil {
		if value, ok := os.LookupEnv("CXRUN_TURN_ID"); ok {
			defaultTurn = &value
		}
	}
	path, err := pendingClosePath(h, host)
	if err != nil {
		return err
	}
	requests, err := readPendingCloses(path)
	if err != nil {
		return err
	}
	prior := requests[observationKey(job, *id)]
	var lookupErr error
	registration := observedRegistration{RunID: *run}
	if prior.ID != "" && (*run == "" || *run == prior.RunID) {
		registration.RunID, registration.Session = prior.RunID, prior.JobSession
	}
	if registration.RunID == "" {
		var r reply
		statusArgs := []string{"status", "--job", job}
		if prior.ID == "" && *id != "" {
			statusArgs = append(statusArgs, "--close-id="+*id)
		}
		r, lookupErr = h.invoke(ctx, 15*time.Second, false, statusArgs...)
		switch {
		case lookupErr == nil && r.code == 0:
			if err = json.Unmarshal(r.data, &registration); err != nil {
				return err
			}
		case errors.Is(lookupErr, ctlExit(9)) || closeNodeUnavailable(r):
			registration = cachedCloseRegistration(h, host, job)
			if lookupErr == nil {
				lookupErr = ctlExit(r.code)
			}
		case lookupErr != nil:
			return lookupErr
		default:
			return r.output()
		}
	}
	if registration.RunID == "" {
		return errors.Join(lookupErr, errors.New("cannot queue close without a known job run ID. Pass --run-id ID if you know the target registration"))
	}
	if lookupErr != nil && prior.ID == "" && *run == "" && !*force {
		// The controller's view may be stale: a job shown as registering or queued can
		// already be running, and a queued close ends it as soon as the node answers.
		diagnosticf("cx close: %s did not answer, so the current state of %s is unknown and it may be running. "+
			"Check it with cx ls when the node answers, or pass --force to queue the close anyway\n", host, job)
		return lookupErr
	}
	source := newCloseSource("cx close")
	source.Reason = *reason
	p := pendingClose{Job: job, RunID: registration.RunID, ID: *id, Turn: turn, DefaultTurn: defaultTurn,
		JobSession: registration.Session, Source: *source.knownFields(), Anonymous: *id == ""}
	if p.Anonymous {
		key := fmt.Sprintf("%q/%d", p.RunID, registration.Restarts-registration.EngineRestarts)
		if target := p.targetTurn(); target != nil {
			key += fmt.Sprintf("/%q", *target)
		}
		p.ID = "controller-close-" + snapSum([]byte(key))
	}
	var queueErr error
	if err = updatePendingCloses(ctx, path, func(requests map[string]pendingClose) bool {
		if queued, ok := requests[p.key()]; ok {
			target := queued.targetTurn()
			if queued.RunID != p.RunID || turn != nil && (target == nil || *target != *turn) {
				queueErr = errCloseIDConflict
			}
			p = queued
			return false
		}
		requests[p.key()] = p
		return true
	}); err != nil {
		return err
	}
	if queueErr != nil {
		return queueErr
	}
	if lookupErr != nil {
		p.reportQueued(host)
		return lookupErr
	}
	r, err := p.send(ctx, h, *timeout)
	if err != nil {
		p.reportQueued(host)
		return err
	}
	if r.diagnostic != "" {
		diagnosticf("%s", r.diagnostic)
	}
	acknowledged := p.acknowledged(r) || r.code == 11
	if !*asJSON {
		if *timeout == 0 && r.code == 124 && acknowledged {
			r.code = 1 // Preserve the ordinary close exit when no deadline was requested.
		}
		r.data = nil
	}
	if !acknowledged {
		p.reportQueued(host)
		if r.code == 0 {
			return ctlExit(9)
		}
		return r.output()
	}
	return errors.Join(r.output(), removePendingCloses(ctx, path, map[string]pendingClose{p.key(): p}))
}

func (p pendingClose) reportQueued(host string) {
	diagnosticf("cx: close queued for %s:%s (%s, cmd-id %q)\n", host, p.Job, pendingCloseText(p.Source.At), p.ID)
}

func (p pendingClose) targetTurn() *string {
	if p.Turn == nil {
		return p.DefaultTurn
	}
	return p.Turn
}

func removePendingCloses(ctx context.Context, path string, done map[string]pendingClose) error {
	if len(done) == 0 {
		return nil
	}
	return updatePendingCloses(ctx, path, func(requests map[string]pendingClose) bool {
		changed := false
		for key, p := range done {
			if current, ok := requests[key]; ok && current.Source == p.Source {
				delete(requests, key)
				changed = true
			}
		}
		return changed
	})
}

// pendingCloseRows reads only the registrations that queued closes target. A
// full listing of a busy node can exceed its deadline, and the requests that
// needed it would then never be delivered. It returns nil if the node did not
// answer; the requests stay queued.
func pendingCloseRows(ctx context.Context, h endpoint, host string, requests map[string]pendingClose) []fields {
	args := []string{"rows", "", ""}
	for _, p := range requests {
		if !slices.Contains(args, p.Job) {
			args = append(args, p.Job)
		}
	}
	rows := []fields{}
	r, err := h.call(ctx, 15*time.Second, args...)
	if err == nil && r.code != 0 {
		err = ctlExit(r.code)
	}
	if err == nil {
		err = decodeRows(r.data, &rows)
	}
	if err != nil {
		diagnosticf("%s: pending close queue: %v\n", host, err)
		return nil
	}
	return rows
}

// A listing of the targeted jobs identifies removed runs and jobs closed elsewhere.
// Resend only requests that still target a live registration.
func replayPendingCloses(ctx context.Context, h endpoint, path string, requests map[string]pendingClose, rows []fields) error {
	if len(requests) == 0 {
		return nil
	}
	byJob := make(map[string]fields, len(rows))
	for _, row := range rows {
		byJob[listingJobID(row)] = row
	}
	done := map[string]pendingClose{}
	for _, key := range slices.Sorted(maps.Keys(requests)) {
		p := requests[key]
		row := byJob[p.Job]
		run, _ := row["run_id"].(string)
		if row == nil || run != "" && (run != p.RunID || row["close_source"] != nil) {
			done[key] = p
			continue
		}
		attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
		r, err := p.send(attempt, h, time.Millisecond)
		cancel()
		if err == nil && (p.acknowledged(r) || r.code == 11) {
			done[key] = p
		}
	}
	if err := removePendingCloses(ctx, path, done); err != nil {
		return err
	}
	for key := range done {
		delete(requests, key)
	}
	return nil
}

func cachedCloseRegistration(h endpoint, host, job string) observedRegistration {
	observed := loadHostObservation(h, host)
	row, asOf := observed.listingForJob(job)
	if registration := observed.Registrations[job]; registration.RunID != "" && registration.AsOf.After(asOf) {
		return registration
	}
	if row != nil {
		run, _ := row["run_id"].(string)
		session, _ := row["session"].(string)
		restartsValue, _ := row["restarts"].(json.Number)
		engineRestartsValue, _ := row["engine_restarts"].(json.Number)
		restarts, _ := restartsValue.Int64()
		engineRestarts, _ := engineRestartsValue.Int64()
		return observedRegistration{RunID: run, Session: session, Restarts: restarts, EngineRestarts: engineRestarts}
	}
	if dir, err := submissionDir(host, job); err == nil {
		if progress, err := readSubmissionProgress(dir); err == nil && progress.State == "submitted" {
			return observedRegistration{RunID: progress.RunID, Session: progress.Session}
		}
	}
	return observedRegistration{}
}

func ctlCloseStatus(ctx context.Context, h endpoint, host, job string) error {
	r, err := h.call(ctx, 30*time.Second, "status", "--job", job)
	_, requests := loadPendingCloses(h, host)
	if err != nil || closeNodeUnavailable(r) {
		if p := oldestPendingClose(requests, job, ""); p.ID != "" {
			diagnosticf("cx: %s:%s (%s)\n", host, job, pendingCloseText(p.Source.At))
			err = errors.Join(err, json.NewEncoder(os.Stdout).Encode(fields{"job": job, "run_id": p.RunID,
				"node_unavailable": true, "pending_close_since": p.Source.At}))
		}
		if err != nil {
			return err
		}
	}
	if r.code != 0 {
		return r.output()
	}
	var registration observedRegistration
	if err = json.Unmarshal(r.data, &registration); err != nil {
		return err
	}
	rememberObservedRegistration(ctx, h, host, job, registration)
	if p := oldestPendingClose(requests, job, registration.RunID); p.ID != "" {
		var row fields
		if err = decodeRows(r.data, &row); err != nil {
			return err
		}
		if row["close_source"] == nil {
			row["pending_close_since"] = p.Source.At
			return json.NewEncoder(os.Stdout).Encode(row)
		}
	}
	return r.output()
}

func markPendingCloseRows(rows []fields, requests map[string]pendingClose, unavailable bool, o ctlOptions, host string) []fields {
	seen := make(map[string]bool, len(rows))
	for _, row := range rows {
		job := listingJobID(row)
		seen[job] = true
		run, _ := row["run_id"].(string)
		if p := oldestPendingClose(requests, job, run); p.ID != "" && row["close_source"] == nil {
			row["pending_close_since"] = p.Source.At
		}
	}
	if unavailable {
		for _, key := range slices.Sorted(maps.Keys(requests)) {
			p := requests[key]
			project, job, qualified := strings.Cut(p.Job, "/")
			if !qualified {
				project, job = "", p.Job
			}
			if seen[p.Job] || !o.selectsJob(host, p.Job) || (o.project != "" && o.project != project) ||
				(o.session != "" && o.session != p.JobSession) {
				continue
			}
			seen[p.Job] = true
			rows = append(rows, fields{"project": project, "job": job, "run_id": p.RunID, "session": p.JobSession,
				"status": "unknown", "node_unavailable": true, "pending_close_since": oldestPendingClose(requests, p.Job, p.RunID).Source.At})
		}
	}
	return rows
}
