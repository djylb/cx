package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/djylb/timeshim"
)

type queuedJob struct {
	ClaimSource    *claimAddress `json:"claim_source,omitempty"`
	OverrideReason *string       `json:"-"`
	Rebase         string        `json:",omitempty"`
	Request        jobSubmission
	Origin         submissionOrigin
	claimScan      *moduleClaimScan
}
type submissionProgress struct {
	SnapshotTransfer *snapshotTransfer `json:"snapshot_transfer,omitempty"`
	OverrideReason   *string           `json:"override_reason,omitempty"`
	ClaimsUnchecked  []string          `json:"claims_unchecked,omitempty"`
	moduleListing
	Code    *int   `json:"rc"`
	Phase   string `json:"phase,omitempty"`
	State   string `json:"status"`
	Job     string `json:"job"`
	Project string `json:"project"`
	Session string `json:"session"`
	Role    string `json:"role"`
	Host    string `json:"host"`
	RunID   string `json:"run_id,omitempty"`
	Reason  string `json:"reason"`
	Log     string `json:"log"`
	Bytes   int64  `json:"uploaded_bytes,omitempty"`
	PID     int    `json:"pid"`
}

func submissionRoot(host string) (string, error) {
	home, e := controllerCacheRoot()
	if e != nil {
		return "", e
	}
	return jobPath(filepath.Join(home, "submissions"), host)
}

func submissionDir(host, id string) (string, error) {
	root, e := submissionRoot(host)
	if e != nil {
		return "", e
	}
	return jobDir(root, id)
}

func lockClaimAdmission(ctx context.Context, project string) (*os.File, error) {
	root, err := controllerCacheRoot()
	if err != nil {
		return nil, err
	}
	dir, err := jobPath(filepath.Join(root, "submission-claims"), project)
	if err != nil {
		return nil, err
	}
	if err = os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	return lockUntil(ctx, filepath.Join(dir, "admission.lock"))
}

func controllerClaims(ctx context.Context, hs endpoints, project string) (map[string]claimObservation, error) {
	rows := make(map[string]claimObservation)
	for host := range hs {
		root, err := submissionRoot(host)
		if err != nil {
			return nil, err
		}
		dir := filepath.Join(root, project)
		jobs, err := os.ReadDir(dir)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		for _, job := range jobs {
			if err = ctx.Err(); err != nil {
				return nil, err
			}
			jobDir, pathErr := jobPath(dir, job.Name())
			if !job.IsDir() || pathErr != nil {
				continue
			}
			s, readErr := readSubmissionProgress(jobDir)
			if os.IsNotExist(readErr) {
				continue
			}
			if readErr != nil {
				return nil, readErr
			}
			// Registration can succeed even if saving the origin fails.
			if s.State == "submit_failed" && s.RunID != "" {
				s.State = "submitted"
			}
			if s.Host == host && s.Project == project && s.Job == job.Name() && len(s.ModuleClaims) > 0 && activeClaimState(s.State) {
				rows[host+":"+project+"/"+s.Job] = claimObservation{moduleListing: s.moduleListing,
					Project: project, Job: s.Job, State: s.State, RunID: s.RunID}
			}
		}
	}
	return rows, ctx.Err()
}

func deployJob(ctx context.Context, hs endpoints, h endpoint, q queuedJob, report func(string, int64), snapshot func(*snapshotTransfer), registered func(string)) error {
	req := q.Request
	if req.Snapshot != "" {
		receipt, err := hs.publishWithSources(ctx, h, req.Snapshot, func(n int64) { report("snapshot", n) })
		snapshot(receipt)
		if err != nil {
			return err
		}
		if len(req.Branches) > 0 {
			m, e := loadSnapshot(req.Snapshot)
			if e != nil {
				return e
			}
			refs := map[string]string{}
			for _, r := range m.Repositories {
				if branch := req.Branches[r.Path]; r.History && branch != nil {
					refs[r.Path] = "refs/heads/" + *branch
				}
			}
			if len(refs) > 0 {
				if e = publishMirrorRefs(ctx, h, req.Snapshot, refs); e != nil {
					return e
				}
			}
		}
	}
	data, e := json.Marshal(req)
	if e != nil {
		return e
	}
	packet := h.SSH != "" || q.Rebase != ""
	var args []string
	if packet {
		if e = sendTask(ctx, h, req, data, func(n int64) { report("packet", n) }); e != nil {
			return e
		}
		args = []string{"start-installed-task", req.ID, snapSum(data)}
	} else {
		args = []string{"start-job", string(data)}
	}
	report("registering", 0)
	var runID string
	register := func() error {
		r, err := h.invoke(ctx, 2*time.Minute, false, args...)
		if err != nil {
			return err
		}
		if r.code == 9 {
			return fmt.Errorf("node registration unconfirmed: %w", ctlExit(9))
		}
		if r.code != 0 {
			registrationErr := r.output()
			if message := strings.TrimSpace(r.diagnostic); message != "" {
				return fmt.Errorf("%s: %w", message, registrationErr)
			}
			return registrationErr
		}
		var receipt status
		if err = json.Unmarshal(r.data, &receipt); err != nil {
			return errors.Join(ctlExit(9), err)
		}
		if receipt.RunID == "" {
			return errors.Join(ctlExit(9), errors.New("node registration receipt has no run ID"))
		}
		runID = receipt.RunID
		return nil
	}
	if packet {
		e = retryTransfer(ctx, register)
	} else {
		e = register()
	}
	if e != nil {
		return e
	}
	registered(runID)
	origin, e := originFile(req.Host, req.ID, runID)
	if e != nil {
		return e
	}
	return writeJSON(origin, q.Origin)
}
func queueJob(ctx context.Context, hs endpoints, q queuedJob, sync, force bool, unchecked *[]string) error {
	req := q.Request
	dir, e := submissionDir(req.Host, req.ID)
	if e != nil {
		return e
	}
	if e = os.MkdirAll(dir, 0700); e != nil {
		return e
	}
	l, e := lockUntil(ctx, filepath.Join(dir, "schedule.lock"))
	if e != nil {
		return e
	}
	defer closeBestEffort(l)
	input := filepath.Join(dir, "input.json")
	data, e := json.Marshal(q)
	if e != nil {
		return e
	}
	worker, e := lockPath(filepath.Join(dir, "worker.lock"), os.O_CREATE)
	if e != nil {
		return e
	}
	var failed bool
	if worker != nil {
		defer func() {
			if worker != nil {
				closeBestEffort(worker)
			}
		}()
		s, progressErr := readInactiveSubmissionProgress(dir)
		if progressErr != nil && !os.IsNotExist(progressErr) {
			return progressErr
		}
		if s.State == "submitted" && req.writableClaim() {
			if unchecked != nil {
				*unchecked = s.ClaimsUnchecked
			}
			reportUncheckedClaims(s.ClaimsUnchecked)
			return submissionInput(input, data, req.Host+":"+req.ID)
		}
		failed = s.State == "submit_failed"
	}
	if failed && !force {
		return errors.New("previous submission failed; use --force to resubmit")
	}
	work := req.moduleWork
	if q.OverrideReason != nil {
		work.ModuleOverride = *q.OverrideReason
	}
	target := claimAddress{Host: req.Host, Job: req.ID}
	scan := q.claimScan
	if scan == nil {
		scan = &moduleClaimScan{}
	}
	var admission *os.File
	releaseAdmission := func() {
		if admission != nil {
			closeBestEffort(admission)
			admission = nil
		}
	}
	if work.writableClaim() && target.project() != "" {
		// Sample nodes outside the admission lock. Every local writer checks
		// the current reservations and publishes its own under the same lock.
		recheck := scan.nodes != nil
		if !recheck {
			recheck, e = scan.sampleForAdmission(ctx, hs, target.project())
		}
		if e == nil && recheck {
			e = scan.refreshConflicts(ctx, hs, target, work)
		}
		if e != nil {
			return notSubmitted(e)
		}
		admission, e = lockClaimAdmission(ctx, target.project())
		if e != nil {
			return e
		}
		defer releaseAdmission()
		// A released writer can reacquire after the initial scan.
		if e = scan.refreshAfterRestart(ctx, hs, target.project(), admission); e != nil {
			return notSubmitted(e)
		}
	}
	unverified, e := scan.checkModuleClaims(ctx, hs, target, q.ClaimSource, work)
	if e != nil {
		return notSubmitted(e)
	}
	if unchecked != nil {
		*unchecked = unverified
	}
	if failed {
		e = atomicWrite(input, data)
	} else {
		e = submissionInput(input, data, req.Host+":"+req.ID)
	}
	if e != nil {
		return e
	}
	if q.OverrideReason != nil && *q.OverrideReason != "" {
		log, err := openJobFile(filepath.Join(dir, "submit.log"), jobFileAppendCreate)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(log, "rebase retry override: %q\n", *q.OverrideReason)
		if err = errors.Join(err, log.Close()); err != nil {
			return err
		}
	}
	if e = rememberRoute(req.ID, req.Host); e != nil {
		return e
	}
	if worker != nil {
		exe, launchErr := os.Executable()
		if launchErr != nil {
			return launchErr
		}
		logPath := filepath.Join(dir, "submit.log")
		log, launchErr := os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
		if launchErr != nil {
			return launchErr
		}
		defer closeBestEffort(log)
		cmd := exec.Command(exe, "node", "submit-worker", req.Host, req.ID)
		cmd.Stderr = log
		rd, wr, launchErr := os.Pipe()
		if launchErr != nil {
			return launchErr
		}
		defer closeBestEffort(rd)
		cmd.Stdout = wr
		p, j, _ := strings.Cut(req.ID, "/")
		queued := submissionProgress{moduleListing: req.listing(), State: "submit_pending", Host: req.Host, Project: p, Job: j,
			Session: req.Session, Role: req.Role, ClaimsUnchecked: unverified, OverrideReason: q.OverrideReason, Reason: "awaiting submission worker", Log: logPath}
		saveQueued := func() error { return writeJSON(filepath.Join(dir, "submission.json"), queued) }
		if req.writableClaim() {
			if e = saveQueued(); e != nil {
				closeBestEffort(wr)
				return e
			}
		}
		closeBestEffort(worker)
		worker = nil
		launchErr = startDetachedWorker(cmd)
		closeBestEffort(wr)
		if launchErr != nil {
			if req.writableClaim() {
				code := 1
				queued.State, queued.Reason, queued.Code = "submit_failed", launchErr.Error(), &code
				return errors.Join(launchErr, saveQueued())
			}
			return launchErr
		}
		releaseAdmission()
		go func() { _ = cmd.Wait() }()
		ack := make(chan error, 1)
		go func() {
			line, ackErr := bufio.NewReader(rd).ReadString('\n')
			if ackErr == nil && line != "ready\n" {
				ackErr = errors.New("unexpected submission acknowledgement")
			}
			ack <- ackErr
		}()
		select {
		case launchErr = <-ack:
			if launchErr != nil {
				return submissionContinues(req.Host, req.ID, launchErr)
			}
		case <-ctx.Done():
			return submissionContinues(req.Host, req.ID, ctx.Err())
		case <-timeshim.After(timeshim.Or(contextClock(ctx)), 5*time.Second):
			return submissionContinues(req.Host, req.ID, errors.New("submission worker acknowledgement timed out"))
		}
	}
	releaseAdmission()
	if sync {
		_, e = observeSubmission(ctx, req.Host, req.ID, "wait", transferLimit)
		if e != nil {
			return submissionContinues(req.Host, req.ID, e)
		}
		if unchecked != nil {
			progress, readErr := readSubmissionProgress(dir)
			if readErr != nil {
				return readErr
			}
			*unchecked = progress.ClaimsUnchecked
		}
		return nil
	}
	return nil
}
func submissionWorker(ctx context.Context, host, id string) (err error) {
	dir, e := submissionDir(host, id)
	if e != nil {
		return e
	}
	l, e := lockUntil(ctx, filepath.Join(dir, "worker.lock"))
	if e != nil {
		return e
	}
	defer closeBestEffort(l)
	var q queuedJob
	if e = readJSON(filepath.Join(dir, "input.json"), &q); e != nil {
		return e
	}
	p, j, _ := strings.Cut(id, "/")
	prior, progressErr := readInactiveSubmissionProgress(dir)
	if progressErr != nil && !os.IsNotExist(progressErr) {
		return progressErr
	}
	if prior.State == "submitted" {
		_, _ = fmt.Fprintln(os.Stdout, "ready")
		return nil
	}
	s := submissionProgress{ClaimsUnchecked: prior.ClaimsUnchecked, OverrideReason: prior.OverrideReason, moduleListing: q.Request.listing(), State: "submitting", Host: host, Job: j, Project: p, Session: q.Request.Session, Role: q.Request.Role, Reason: "waiting for executor registration", PID: os.Getpid(), Log: filepath.Join(dir, "submit.log")}
	path := filepath.Join(dir, "submission.json")
	if e = writeJSON(path, s); e != nil {
		return e
	}
	_, _ = fmt.Fprintln(os.Stdout, "ready")
	os.Stdout = os.Stderr // Parent closes the acknowledgement pipe after this line.
	if q.Request.ModuleOverride != "" {
		diagnosticf("cx: module override for %s (%q)\n", strings.Join(q.Request.Modules, ", "), q.Request.ModuleOverride)
	}
	var runID string
	defer func() {
		code := 0
		uncertain := s.Phase == "registering" && runID == "" && (errors.Is(err, ctlExit(9)) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled))
		if err != nil {
			code = 1
			if exit, ok := errors.AsType[ctlExit](err); ok {
				code = int(exit)
			}
			s.State = "submit_failed"
			if uncertain {
				s.State = "submit_unverified"
			}
			s.Reason = err.Error()
		} else {
			s.State = "submitted"
			s.Reason = ""
		}
		s.Code = &code
		s.RunID = runID
		err = errors.Join(err, writeJSON(path, s))
	}()
	hs, e := loadEndpoints()
	if e != nil {
		return e
	}
	h, e := hs.get(host)
	if e != nil {
		return e
	}
	ctx, cancel := context.WithTimeout(ctx, transferLimit)
	defer cancel()
	if h.SSH != "" {
		if e = deploy(ctx, hs, host); e != nil {
			return e
		}
		h = hs[host]
	}
	// The claim check ran once in queueJob, before the worker started.
	report := func(phase string, n int64) {
		s.Phase = phase
		if phase != "registering" {
			s.Bytes = n
		}
		_ = writeJSON(path, s)
	}
	return deployJob(ctx, hs, h, q, report, func(receipt *snapshotTransfer) {
		s.SnapshotTransfer = receipt
		report("snapshot", s.Bytes)
	}, func(run string) {
		// The node owns the job from here; record that so close and other
		// node operations need not wait for the worker to finish.
		runID, s.RunID = run, run
		_ = writeJSON(path, s)
	})
}
func readSubmissionProgress(dir string) (submissionProgress, error) {
	var s submissionProgress
	path := filepath.Join(dir, "submission.json")
	if err := readJSON(path, &s); err != nil || s.State != "submitting" {
		return s, err
	}
	l, err := lockPath(filepath.Join(dir, "worker.lock"), os.O_CREATE)
	if err != nil || l == nil {
		return s, err
	}
	defer closeBestEffort(l)
	return readInactiveSubmissionProgress(dir)
}

// The caller owns worker.lock, so a submitting record is from a stopped worker.
func readInactiveSubmissionProgress(dir string) (submissionProgress, error) {
	var s submissionProgress
	err := readJSON(filepath.Join(dir, "submission.json"), &s)
	if err == nil && s.State == "submitting" {
		s.State = "submit_failed"
		if len(s.ModuleClaims) != 0 {
			s.State = "submit_unverified"
		}
		s.Reason = "submission worker stopped before confirming registration"
		code := 125
		s.Code = &code
	}
	return s, err
}

func observeSubmission(ctx context.Context, host, id, op string, limit time.Duration) (bool, error) {
	dir, e := submissionDir(host, id)
	if e != nil {
		return false, e
	}
	end := time.Now().Add(limit)
	for {
		s, e := readSubmissionProgress(dir)
		if os.IsNotExist(e) {
			return false, nil
		}
		if e != nil {
			return false, e
		}
		if s.State == "submitted" {
			return false, nil
		}
		if op == "status" || op == "show" {
			return true, json.NewEncoder(os.Stdout).Encode(s)
		}
		if s.State == "submit_failed" || s.State == "submit_unverified" {
			diagnosticf("%v\n", s.Reason)
			return true, ctlExit(8)
		}
		if op != "tail" && op != "wait" && op != "adopt" {
			if s.State == "submitting" && s.RunID != "" {
				// The node registered the job; only the submission worker is still finishing.
				return false, nil
			}
			return true, errors.New("job is being submitted")
		}
		if time.Now().After(end) {
			return true, ctlExit(124)
		}
		if e = pause(ctx, min(150*time.Millisecond, time.Until(end))); e != nil {
			return true, e
		}
	}
}

// notSubmitted marks a timeout of the module claim check, which runs before
// anything reaches the node, so the same command can simply be retried.
func notSubmitted(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("module claim check: %w; nothing was submitted, retry the same command", err)
	}
	return err
}

// submissionContinues reports a controller-side failure after the detached submission worker started. The
// worker finishes the submission on its own, so the caller must check the job instead of submitting it again.
func submissionContinues(host, id string, err error) error {
	return backgroundSubmission{fmt.Errorf("%w; the submission continues in the background and the job may already be queued. "+
		"Check it with cx ls %s:%s or wait with cx wait --job %s:%s; do not resubmit", err, host, id, host, id)}
}

// backgroundSubmission marks an error raised after the detached submission worker took over.
type backgroundSubmission struct{ error }

func (b backgroundSubmission) Unwrap() error { return b.error }

// submissionInput records a job's submitted input. The record is immutable: a job
// name that was already submitted with other input cannot be reused in place.
func submissionInput(input string, data []byte, job string) error {
	if old, err := readSharedFile(input); err == nil && !bytes.Equal(old, data) {
		return fmt.Errorf("%s was already submitted with different input. Continue it with cx resume or cx say, "+
			"run cx clean %s first to reuse the name, or submit under a new tag", job, job)
	}
	return snapImmutable(input, data)
}
