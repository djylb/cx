package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/djylb/timeshim"
)

const maxCloseObservation = 6 * time.Hour

var errCloseIDConflict = errors.New("close ID already has a different request")

type closeOptions struct {
	json, recheckShared bool
	timeout             time.Duration
}

func validateCloseObservation(limit time.Duration) error {
	if limit < 0 || limit > maxCloseObservation {
		return fmt.Errorf("close timeout must be between 0 and %s", maxCloseObservation)
	}
	return nil
}

// The immutable intent and receipts outlive the job directory. Repeating an
// explicit ID after clean or resubmission cannot target the new registration.
type closeOperation struct {
	root, dir, job, slot string
}

type closeIntent struct {
	Source       *closeSource `json:"close_source,omitempty"`
	ID           string       `json:"cmd_id"`
	RunID        string       `json:"run_id"`
	Directory    string       `json:"directory"`
	Resumes      int          `json:"resumes"`
	Turn         *string      `json:"turn_id,omitempty"`
	InitialFinal *stateCursor `json:"initial_final,omitempty"`
}

func (i closeIntent) identity() jobIdentity { return jobIdentity{run: i.RunID, key: i.Directory} }

func (i closeIntent) check(dir string, s status) error {
	if s.Restarts-s.EngineRestarts != i.Resumes {
		return errJobReplaced
	}
	return i.identity().check(dir, s)
}

type closeJobState struct {
	Status     string `json:"status,omitempty"`
	Generation uint64 `json:"generation"`
	Terminal   bool   `json:"terminal"`
	ExitCode   *int64 `json:"exit_code,omitempty"`
}

func closeJobStateOf(s status) closeJobState {
	return closeJobState{s.State, s.Generation, s.final, s.ExitCode}
}

type closeTerminal struct {
	Cursor stateCursor   `json:"cursor"`
	Job    closeJobState `json:"job_state"`
}

type closeReceipt struct {
	Cleanup  string `json:"cleanup"`
	Checkout string `json:"checkout,omitempty"`
	Error    string `json:"error,omitempty"`
}

type closeView struct {
	JobID string `json:"job"`
	ID    string `json:"cmd_id"`
	RunID string `json:"run_id"`
	Phase string `json:"phase,omitempty"`
	closeJobState
	closeReceipt
}

func newCloseOperation(root, dir, id string) (closeOperation, error) {
	job, err := filepath.Rel(root, dir)
	if err != nil {
		return closeOperation{}, err
	}
	job = filepath.ToSlash(job)
	slot := filepath.Join(root, ".job-locks", ".close", snapSum([]byte(stateEntryName(job))), snapSum([]byte(id)))
	return closeOperation{root, dir, job, slot}, nil
}

func (o closeOperation) publish(name string, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return publishImmutable(filepath.Join(o.slot, name), data, o.root)
}

func openCloseOperation(ctx context.Context, root, dir string, marker markerOptions) (closeOperation, closeIntent, error) {
	guard, err := registryLock(ctx, root)
	if err != nil {
		return closeOperation{}, closeIntent{}, err
	}
	defer closeBestEffort(guard)
	var initial closeIntent
	if marker.ID == "" {
		initial, err = closeIntentFor(dir, marker)
		if err != nil {
			return closeOperation{}, closeIntent{}, err
		}
		key := fmt.Sprintf("%q/%q/%d", initial.RunID, initial.Directory, initial.Resumes)
		if initial.Turn != nil {
			key += fmt.Sprintf("/%q", *initial.Turn)
		}
		marker.ID = "close-" + snapSum([]byte(key))
		initial.ID = marker.ID
	}
	o, err := newCloseOperation(root, dir, marker.ID)
	if err != nil {
		return o, closeIntent{}, err
	}
	var intent closeIntent
	err = readJSON(filepath.Join(o.slot, "intent.json"), &intent)
	if err == nil {
		if marker.ID != intent.ID || marker.Turn != nil && (intent.Turn == nil || *marker.Turn != *intent.Turn) {
			return o, closeIntent{}, errCloseIDConflict
		}
		if marker.ExpectedRun != "" && marker.ExpectedRun != intent.RunID {
			return o, closeIntent{}, errJobReplaced
		}
		return o, intent, nil
	}
	if !os.IsNotExist(err) {
		return o, closeIntent{}, err
	}
	if err = ctx.Err(); err != nil {
		return o, closeIntent{}, err
	}
	if initial.ID == "" {
		initial, err = closeIntentFor(dir, marker)
		if err != nil {
			return o, closeIntent{}, err
		}
	}
	return o, initial, o.publish("intent.json", initial)
}

func closeIntentFor(dir string, marker markerOptions) (closeIntent, error) {
	id, s, cursor, err := captureJobIdentity(dir)
	if err != nil {
		return closeIntent{}, err
	}
	if marker.ExpectedRun != "" && marker.ExpectedRun != id.run {
		return closeIntent{}, errJobReplaced
	}
	if marker.Turn == nil {
		marker.Turn = marker.DefaultTurn
		if marker.Turn == nil {
			if turn, ok := os.LookupEnv("CXRUN_TURN_ID"); ok {
				marker.Turn = &turn
			}
		}
	}
	intent := closeIntent{ID: marker.ID, RunID: id.run, Directory: id.key, Resumes: s.Restarts - s.EngineRestarts, Turn: marker.Turn, Source: marker.Source}
	if s.final {
		intent.InitialFinal = &cursor
	}
	return intent, nil
}

func (o closeOperation) start(ctx context.Context, id string, shared bool) (<-chan error, error) {
	schedule, err := lockUntil(ctx, filepath.Join(o.slot, "schedule.lock"))
	if err != nil {
		return nil, err
	}
	defer closeBestEffort(schedule)
	worker := filepath.Join(o.slot, "worker.lock")
	lease, err := lockPath(worker, os.O_CREATE)
	if err != nil || lease == nil {
		return nil, err
	}
	if err = lease.Close(); err != nil {
		return nil, err
	}
	if _, err = os.Stat(o.receiptPath(shared)); !os.IsNotExist(err) {
		return nil, err
	}
	exe, err := os.Executable()
	if err != nil {
		return nil, err
	}
	root, err := filepath.Abs(o.root)
	if err != nil {
		return nil, err
	}
	args := []string{"node", "close-worker", root, o.job, id}
	if shared {
		args = append(args, "shared")
	}
	cmd := exec.Command(exe, args...)
	cmd.Dir = root
	log, err := openJobFile(filepath.Join(o.slot, "worker.log"), jobFileAppendCreate)
	if err != nil {
		return nil, err
	}
	defer closeBestEffort(log)
	cmd.Stdout, cmd.Stderr = log, log
	// A close launched from a job's shell is an independent host worker.
	// Strip inherited process markers so the job reaper skips it.
	cmd.Env = overrideEnv(cmd.Environ(), []string{"CXRUN_RUN", "CXRUN_JOB", "CXRUN_TURN_ID"})
	if store := os.Getenv("CX_SNAPSHOT_STORE"); store != "" && !filepath.IsAbs(store) {
		store, err = filepath.Abs(store)
		if err != nil {
			return nil, err
		}
		cmd.Env = overrideEnv(cmd.Env, []string{"CX_SNAPSHOT_STORE=" + store})
	}
	if err = startDetachedWorker(cmd); err != nil {
		return nil, err
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	// Avoid starting duplicate workers between exec and the child's first
	// instruction. The observer and scheduler can both exit once it owns the lease.
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for {
		select {
		case err := <-done:
			if err != nil {
				return nil, o.workerError(id, err)
			}
			return nil, nil
		default:
		}
		lease, err := lockPath(worker, 0)
		if err != nil || lease == nil {
			return done, err
		}
		closeBestEffort(lease)
		if err := pause(startup, 20*time.Millisecond); err != nil {
			return done, nil // The child was started and has its own context.
		}
	}
}

func nodeClose(ctx context.Context, root, dir string, opts closeOptions, marker markerOptions, out io.Writer) error {
	if err := validateCloseObservation(opts.timeout); err != nil {
		return err
	}
	o, intent, err := openCloseOperation(ctx, root, dir, marker)
	if err != nil {
		if marker.ExpectedRun != "" && (errors.Is(err, errJobReplaced) || errors.Is(err, errCloseIDConflict)) {
			v := closeView{JobID: o.job, ID: marker.ID, RunID: marker.ExpectedRun,
				closeReceipt: closeReceipt{Cleanup: "superseded", Error: err.Error()}}
			return v.output(opts, out)
		}
		return err
	}
	// Explicit IDs always attach to the same operation. An anonymous retry
	// can revisit an intentionally retained checkout once it is unused.
	shared := (marker.ID == "" || opts.recheckShared) && o.sharedCheckoutUnused(ctx, intent)
	done, err := o.start(ctx, intent.ID, shared)
	if err != nil {
		return fmt.Errorf("start close worker (cmd-id %q): %w", intent.ID, err)
	}
	return o.observe(ctx, intent, opts, done, shared, out)
}

func (o closeOperation) receiptPath(shared bool) string {
	if shared {
		return filepath.Join(o.slot, "checkout.json")
	}
	return filepath.Join(o.slot, "receipt.json")
}

func (o closeOperation) sharedCheckoutUnused(ctx context.Context, i closeIntent) bool {
	var prior closeReceipt
	if err := readJSON(o.receiptPath(false), &prior); err != nil || prior.Checkout != "shared" {
		return false
	}
	if _, err := os.Stat(o.receiptPath(true)); !os.IsNotExist(err) {
		return false
	}
	s, _, err := loadJobStatus(o.dir)
	if err != nil || !s.final || i.check(o.dir, s) != nil {
		return false
	}
	work, err := workDir(o.dir, s)
	if err != nil || privateWorkspaceID(o.root, work) == "" {
		return false
	}
	user, err := workspaceUser(ctx, o.root, work, "")
	return err == nil && user == ""
}

func (o closeOperation) view(i closeIntent) (closeView, error) {
	v := closeView{JobID: o.job, ID: i.ID, RunID: i.RunID, closeReceipt: closeReceipt{Cleanup: "pending"}}
	err := readJSON(o.receiptPath(false), &v.closeReceipt)
	if err != nil && !os.IsNotExist(err) {
		return v, err
	}
	if v.Checkout == "shared" {
		var released closeReceipt
		if err = readJSON(o.receiptPath(true), &released); err == nil {
			v.Checkout = released.Checkout
		} else if !os.IsNotExist(err) {
			return v, err
		}
	}
	var terminal closeTerminal
	err = readJSON(filepath.Join(o.slot, "terminal.json"), &terminal)
	if err == nil {
		v.closeJobState = terminal.Job
	} else if !os.IsNotExist(err) {
		return v, err
	} else if s, cursor, statusErr := loadJobStatus(o.dir); statusErr == nil && i.check(o.dir, s) == nil && (i.InitialFinal == nil || *i.InitialFinal == cursor) {
		v.closeJobState = closeJobStateOf(s)
	}
	if v.Cleanup == "pending" {
		v.Phase = "waiting_terminal"
		if v.Terminal {
			v.Phase = "waiting_teardown"
			if _, err := os.Stat(filepath.Join(o.slot, "cleanup.json")); err == nil {
				v.Phase = "cleaning"
			} else if !os.IsNotExist(err) {
				return v, err
			}
		}
	}
	return v, nil
}

func (o closeOperation) observe(ctx context.Context, i closeIntent, opts closeOptions, done <-chan error, shared bool, out io.Writer) error {
	clock := timeshim.Or(contextClock(ctx))
	limit := opts.timeout
	if limit == 0 {
		limit = 60 * time.Second
	}
	start := clock.Now()
	deadline := start.Add(limit)
	var terminalObserved bool
	for {
		v, err := o.view(i)
		if err != nil {
			return err
		}
		if opts.timeout == 0 && v.Terminal && !terminalObserved {
			terminalObserved = true
			deadline = clock.Now().Add(5 * time.Second)
		}
		if opts.timeout == 0 && v.Phase == "cleaning" {
			deadline = start.Add(controlCallIdle - 15*time.Second)
		}
		if shared && v.Checkout == "shared" && done != nil {
			v.Cleanup = "pending"
		}
		if v.Cleanup != "pending" {
			return v.output(opts, out)
		}
		if ctx.Err() != nil || !clock.Now().Before(deadline) {
			return errors.Join(v.output(opts, out), ctx.Err())
		}
		select {
		case err := <-done:
			if err != nil {
				return o.workerError(i.ID, err)
			}
			done = nil
			continue // Read the receipt published before the worker exited.
		default:
		}
		_ = timeshim.Sleep(ctx, clock, min(deadline.Sub(clock.Now()), 50*time.Millisecond))
	}
}

func (o closeOperation) workerError(id string, err error) error {
	path := filepath.Join(o.slot, "worker.log")
	if data, readErr := readSharedFile(path); readErr == nil && len(data) > 0 {
		return fmt.Errorf("close worker exited without a receipt (cmd-id %q): %s: %w", id, strings.TrimSpace(string(data)), err)
	}
	return fmt.Errorf("close worker exited without a receipt (cmd-id %q, log %s): %w", id, path, err)
}

func (v closeView) output(opts closeOptions, out io.Writer) error {
	if opts.json {
		if err := json.NewEncoder(out).Encode(v); err != nil {
			return err
		}
	}
	switch v.Cleanup {
	case "complete":
		return nil
	case "pending":
		message := fmt.Sprintf("close is still pending (cmd-id %q)", v.ID)
		if v.Terminal {
			message = fmt.Sprintf("job reached terminal state %q (generation %d). Runner teardown or close cleanup is still pending (cmd-id %q)", v.Status, v.Generation, v.ID)
		}
		message += ". The node continues the close. Wait for the same operation by repeating close with its --cmd-id"
		if opts.json || opts.timeout > 0 {
			diagnosticf("cx: %s\n", message)
			return ctlExit(124)
		}
		return errors.New(message)
	case "failed", "withdrawn":
		return fmt.Errorf("close cleanup %s (cmd-id %q): %s. Check job status before issuing a new close request with a different --cmd-id", v.Cleanup, v.ID, v.Error)
	default:
		return fmt.Errorf("close cleanup %s (cmd-id %q): %s", v.Cleanup, v.ID, v.Error)
	}
}

func closeWorker(ctx context.Context, args []string) error {
	shared := len(args) == 4 && args[3] == "shared"
	if len(args) != 3 && !shared || args[2] == "" {
		return errors.New("invalid close worker request")
	}
	root, job, id := args[0], args[1], args[2]
	dir, err := jobDir(root, job)
	if err != nil {
		return err
	}
	o, err := newCloseOperation(root, dir, id)
	if err != nil {
		return err
	}
	lease, err := lockUntil(ctx, filepath.Join(o.slot, "worker.lock"))
	if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
		return nil // Another already-started worker owns this operation.
	}
	if err != nil {
		return err
	}
	defer closeBestEffort(lease)
	if _, err = os.Stat(o.receiptPath(shared)); !os.IsNotExist(err) {
		return err
	}
	var i closeIntent
	if err = readJSON(filepath.Join(o.slot, "intent.json"), &i); err != nil {
		return err
	}
	if i.ID != id || i.Directory == "" {
		return errors.New("invalid close intent")
	}
	ctx, cancel := context.WithTimeout(ctx, transferLimit)
	defer cancel()
	if shared {
		var terminal closeTerminal
		if err := readJSON(filepath.Join(o.slot, "terminal.json"), &terminal); err != nil {
			return err
		}
		return o.cleanTerminal(ctx, i, terminal, true)
	}
	return o.complete(ctx, i)
}

func (o closeOperation) complete(ctx context.Context, i closeIntent) error {
	var terminal closeTerminal
	err := readJSON(filepath.Join(o.slot, "terminal.json"), &terminal)
	if os.IsNotExist(err) {
		var closing *closeConfirmation
		for {
			closing, err = o.waitTerminal(ctx, i)
			if !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
				break
			}
			if err = timeshim.Sleep(ctx, timeshim.Or(contextClock(ctx)), 100*time.Millisecond); err != nil {
				break
			}
		}
		if err == nil && closing == nil {
			return o.publish("receipt.json", closeReceipt{Cleanup: "withdrawn", Error: "the target turn no longer applies"})
		}
		if err == nil {
			terminal = closeTerminal{closing.cursor, closeJobStateOf(closing.status)}
			err = o.publish("terminal.json", terminal)
		}
	}
	if err == nil {
		err = o.cleanTerminal(ctx, i, terminal, false)
	}
	if err == nil {
		return nil // The success receipt was committed while ownership was held.
	}
	if errors.Is(err, errJobReplaced) || errors.Is(err, errNotRegistered) {
		return o.publish("receipt.json", closeReceipt{Cleanup: "superseded", Error: "the job was replaced or resumed. Check current job status"})
	}
	return o.publish("receipt.json", closeReceipt{Cleanup: "failed", Error: err.Error()})
}

func (o closeOperation) beginDelivery(ctx context.Context, i closeIntent) (status, stateCursor, stateRecord, error) {
	guard, err := registryLock(ctx, o.root)
	if err != nil {
		return status{}, stateCursor{}, stateRecord{}, err
	}
	defer closeBestEffort(guard)
	s, cursor, err := loadJobStatus(o.dir)
	if err == nil {
		err = i.check(o.dir, s)
	}
	if err != nil {
		return status{}, stateCursor{}, stateRecord{}, err
	}
	if i.InitialFinal != nil && *i.InitialFinal != cursor {
		return status{}, stateCursor{}, stateRecord{}, errJobReplaced
	}
	if s.final && i.InitialFinal != nil {
		return s, cursor, stateRecord{}, nil
	}
	id := i.identity()
	record, err := publishControlFor(ctx, o.dir, &id, "close", markerOptions{Turn: i.Turn, ID: i.ID, Source: i.Source}, nil)
	return s, cursor, record, err
}

func (o closeOperation) waitTerminal(ctx context.Context, i closeIntent) (*closeConfirmation, error) {
	s, cursor, record, err := o.beginDelivery(ctx, i)
	if err != nil {
		return nil, err
	}
	id := i.identity()
	if closeWasWithdrawn(o.dir, record) {
		return nil, nil
	}
	if s.final {
		return &closeConfirmation{id, s, cursor}, nil
	}
	if record.Seq == 0 {
		record.ID = i.ID // Terminal publication won the race with the inbox append.
	}
	return awaitDeliveredClose(ctx, o.dir, id, s, cursor, record, i.check)
}

func (o closeOperation) cleanTerminal(ctx context.Context, i closeIntent, terminal closeTerminal, shared bool) error {
	for {
		s, cursor, err := loadJobStatus(o.dir)
		if err != nil {
			return err
		}
		confirmation := closeConfirmation{i.identity(), s, terminal.Cursor}
		if err = confirmation.check(o.dir, s, cursor); err != nil {
			return err
		}
		free, err := probeJobOwner(o.dir)
		if os.IsNotExist(err) {
			return errJobReplaced
		}
		if err != nil {
			return err
		}
		if free {
			finished, err := o.tryCleanup(ctx, i, terminal.Cursor, shared)
			if err != nil || finished {
				return err
			}
		}
		if err := timeshim.Sleep(ctx, timeshim.Or(contextClock(ctx)), 100*time.Millisecond); err != nil {
			return fmt.Errorf("waiting for runner teardown (%s): %w", filepath.Join(o.dir, "owner.lock"), err)
		}
	}
}

func (o closeOperation) tryCleanup(ctx context.Context, i closeIntent, final stateCursor, shared bool) (bool, error) {
	// Acquire the ordinary workspace -> registry -> owner sequence. Drop
	// these locks and probe again if another operation won the owner race.
	var c config
	if err := readJobConfig(o.dir, &c); err != nil {
		return false, err
	}
	bound, err := bindWorkspace(o.root, c.Dir)
	if err != nil && !os.IsNotExist(err) {
		return false, err
	}
	// Include the checkout owner when the job was a borrower (for example,
	// a fork). Explicit working directories may have been removed already.
	unlock, err := bound.lock(ctx, o.root, o.job)
	if err != nil {
		if errors.Is(err, errJobReplaced) {
			return false, nil // The borrowed path changed; bind it again.
		}
		return false, closeLockError(ctx, err)
	}
	defer unlock()
	r, release, err := lockTerminalJob(ctx, o.root, o.dir, c.Dir, func(s status, cursor stateCursor) error {
		confirmation := closeConfirmation{i.identity(), s, final}
		return confirmation.check(o.dir, s, cursor)
	})
	if err != nil || r == nil {
		return false, closeLockError(ctx, err)
	}
	defer release()
	if !shared {
		if err = o.publish("cleanup.json", struct{}{}); err != nil {
			return false, err
		}
		if err = r.reclaimTerminal(ctx); err != nil {
			return false, err
		}
		err = removeJobTemp(ctx, o.dir)
	}
	checkout, releaseErr := r.releaseClosedWorkspace()
	if err = errors.Join(err, releaseErr); err != nil {
		return false, err
	}
	if shared {
		if checkout == "released" {
			return true, o.publish("checkout.json", closeReceipt{Checkout: checkout})
		}
		return true, nil
	}
	return true, o.publish("receipt.json", closeReceipt{Cleanup: "complete", Checkout: checkout})
}

// lockTerminalJob takes ownership of an ended job that passes check, for a
// caller that holds its workspace lock. The runner is nil if the job is busy.
func lockTerminalJob(ctx context.Context, root, dir, cwd string, check func(status, stateCursor) error) (*runner, func(), error) {
	registry, err := registryLock(ctx, root)
	if err != nil {
		return nil, nil, err
	}
	defer closeBestEffort(registry)
	s, cursor, err := loadJobStatus(dir)
	if err != nil {
		return nil, nil, err
	}
	if err = check(s, cursor); err != nil {
		return nil, nil, err
	}
	owner, err := openJobOwner(ctx, dir, jobFileLockExisting)
	if err != nil || owner == nil {
		return nil, nil, err
	}
	locked := false
	defer func() {
		if !locked {
			closeBestEffort(owner)
		}
	}()
	if s, cursor, err = loadJobStatus(dir); err != nil {
		return nil, nil, err
	}
	if err = check(s, cursor); err != nil {
		return nil, nil, err
	}
	var current config
	if err = readJobConfig(dir, &current); err != nil {
		return nil, nil, err
	}
	if current.RunID != s.RunID || current.Dir != cwd {
		return nil, nil, errJobReplaced
	}
	locked = true
	return &runner{root: root, dir: dir, c: current, s: s, ctx: ctx}, func() { closeBestEffort(owner) }, nil
}

func closeLockError(ctx context.Context, err error) error {
	if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
		return nil // One lock attempt expired, the detached worker can still wait.
	}
	return err
}

func printCloseRegistration(ctx context.Context, root, dir, id string) error {
	o, err := newCloseOperation(root, dir, id)
	if err != nil {
		return err
	}
	var intent closeIntent
	err = readJSON(filepath.Join(o.slot, "intent.json"), &intent)
	if os.IsNotExist(err) {
		return printStatus(ctx, dir)
	}
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(observedRegistration{RunID: intent.RunID})
}
