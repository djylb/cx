package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/djylb/timeshim"
)

// turnEngine is the engine-specific half of an engine that runs one CLI process per turn and
// reads its JSON event lines from stdout. turnSession owns the process, its output and the
// turn lifecycle; continuity between turns comes from the engine's own session ID.
type turnEngine[E any] interface {
	// command prepares the turn's CLI process: arguments, directory, environment and stdin.
	// control lists variables that must hold after the job's own environment is applied,
	// as NAME=VALUE, or NAME alone to remove the variable.
	command(r *runner, input any) (cmd *exec.Cmd, control []string, err error)
	// session returns the engine session ID an event names, or "".
	session(E) string
	// event maps one output event onto cx events.
	event(r *runner, e E) error
	// outcome reports the turn after its process ended with exitErr, including when the
	// runner stops mid-turn.
	outcome(r *runner, exitErr error) turnOutcome
	// fork creates the job's session from r.c.ForkThread and returns its ID.
	fork(r *runner) (string, error)
	// detaches reports that the CLI starts processes outside its process group, which the
	// session reaps by their job marker when a turn ends.
	detaches() bool
	// reset forgets the previous turn's state.
	reset()
}

// turnOutcome is the engine's account of one finished turn.
type turnOutcome struct {
	// usage is this turn's consumption; total, when set, is the engine's whole-job total
	// and takes precedence.
	usage, total *tokenCounts
	// text is the final agent message, or the failure description.
	text        string
	failed      bool
	rateLimited bool
}

// turnProcess is the runner's handle on the active per-turn engine.
type turnProcess interface {
	start(r *runner, input any, id string) error
	interrupt(r *runner)
}

type turnFrame[E any] struct {
	err   error
	event E
	end   bool
}

// The exit grace applies only to a blocked pipe read. Decoding can spend
// arbitrary time waiting for the runner to consume already buffered events.
type turnOutput struct {
	file    *os.File
	timer   timeshim.Timer
	clock   timeshim.Clock
	grace   time.Duration
	mu      sync.Mutex
	reading bool
	exited  bool
	expired bool
}

func (p *turnOutput) arm() {
	var timer timeshim.Timer
	timer = timeshim.Or(p.clock).AfterFunc(p.grace, func() {
		p.mu.Lock()
		current := p.timer == timer && p.reading
		if current {
			p.timer = nil
			p.expired = true
		}
		p.mu.Unlock()
		if current {
			closeBestEffort(p.file)
		}
	})
	p.timer = timer
}

func (p *turnOutput) childExited() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.exited = true
	if p.reading {
		p.arm()
	}
}

func (p *turnOutput) Read(buf []byte) (int, error) {
	p.mu.Lock()
	if p.expired {
		p.mu.Unlock()
		return 0, io.EOF
	}
	p.reading = true
	if p.exited {
		p.arm()
	}
	p.mu.Unlock()
	n, err := readTurnPipe(p.file, buf)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.reading = false
	if p.timer != nil {
		p.timer.Stop()
		p.timer = nil
	}
	if p.expired && errors.Is(err, os.ErrClosed) {
		err = io.EOF
	}
	return n, err
}

// decodeTurnOutput reads JSON events until the stream ends or send declines one.
func decodeTurnOutput[E any](reader io.Reader, send func(turnFrame[E]) bool) error {
	dec := json.NewDecoder(reader)
	for {
		var ev E
		if err := dec.Decode(&ev); err != nil {
			return err
		}
		if !send(turnFrame[E]{event: ev}) {
			return nil
		}
	}
}

type turnSession[E any] struct {
	engine turnEngine[E]
	// label names the engine in failure messages.
	label string
	// owned lists the marked processes the turn's CLI started, recorded while it runs.
	owned       []process
	cmd         *exec.Cmd
	stdout      *os.File
	exited      <-chan struct{}
	frames      chan turnFrame[E]
	stop        chan struct{}
	done        chan struct{}
	interrupted bool
}

func (s *turnSession[E]) interrupt(r *runner) {
	if s.cmd != nil {
		s.interrupted = true
		select {
		case <-s.exited:
		default:
			s.recordOwned(r)
			killTree(s.cmd)
		}
	}
}

// recordOwned adds the processes the running CLI started outside its group.
func (s *turnSession[E]) recordOwned(r *runner) {
	if !s.engine.detaches() || runtime.GOOS == "windows" || s.cmd == nil || s.cmd.Process == nil {
		return
	}
	for _, p := range r.descendants(s.cmd.Process.Pid) {
		if !slices.ContainsFunc(s.owned, func(o process) bool { return o.PID == p.PID && o.Start == p.Start }) {
			s.owned = append(s.owned, p)
		}
	}
}

// reapOwned ends the recorded processes that outlived the CLI. An aborted turn ends them
// at once; after a normal exit they get the usual grace to finish.
func (s *turnSession[E]) reapOwned(r *runner, aborted bool) error {
	owned := s.owned
	s.owned = nil
	return r.reapOwned(owned, aborted)
}

func (s *turnSession[E]) join() error {
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case <-s.done:
		return nil
	case <-timer.C:
		return errReapDeadline
	}
}

// shutdown stops an active turn when the runner exits. Usage the turn already reported is
// kept, since no turn completion will record it.
func (s *turnSession[E]) shutdown(r *runner) error {
	if s.cmd == nil {
		return nil
	}
	s.interrupt(r)
	close(s.stop)
	closeBestEffort(s.stdout)
	err := errors.Join(s.join(), s.reapOwned(r, true))
	s.cmd = nil
	r.s.EnginePID = 0
	return errors.Join(err, recordTurnUsage(r, s.engine.outcome(r, nil)))
}

// start runs one turn's CLI process and begins the turn.
func (s *turnSession[E]) start(r *runner, input any, id string) error {
	s.engine.reset()
	s.owned = nil
	cmd, control, err := s.engine.command(r, input)
	if err != nil {
		return err
	}
	cmd.WaitDelay = 2 * time.Second
	r.c.mark(cmd, r.dir)
	cmd.Env = overrideEnv(cmd.Env, control)
	log, err := openJobFile(filepath.Join(r.dir, "server.stderr.log"), jobFileAppendCreate)
	if err != nil {
		return err
	}
	stderr, flush := r.c.secret.output(cmd, log)
	cmd.Stderr = stderr
	out, outWriter, err := os.Pipe()
	if err != nil {
		_ = log.Close()
		return err
	}
	cmd.Stdout = outWriter
	tree, err := r.c.startCachedCommand(cmd)
	_ = outWriter.Close()
	if err != nil {
		_ = out.Close()
		_ = log.Close()
		return err
	}
	s.cmd, s.stdout = cmd, out
	frames := make(chan turnFrame[E], 8)
	stop, done := make(chan struct{}), make(chan struct{})
	s.frames, s.stop, s.done = frames, stop, done
	s.interrupted = false
	output := &turnOutput{file: out, grace: 2 * time.Second}
	waited := make(chan error, 1)
	exited := make(chan struct{})
	s.exited = exited
	go func() {
		waitErr := cmd.Wait()
		close(exited)
		output.childExited()
		waited <- waitErr
	}()
	go func() {
		defer close(done)
		defer closeBestEffort(out)
		send := func(f turnFrame[E]) bool {
			select {
			case frames <- f:
				return true
			case <-stop:
				return false
			}
		}
		streamErr := decodeTurnOutput(output, send)
		if streamErr != nil && !errors.Is(streamErr, io.EOF) {
			select {
			case <-exited:
			default:
				killTree(cmd)
			}
		}
		waitErr := <-waited
		if errors.Is(waitErr, exec.ErrWaitDelay) {
			waitErr = nil
		}
		waitErr = errors.Join(waitErr, tree.cleanup(), flush(), log.Close())
		if errors.Is(streamErr, io.EOF) {
			streamErr = nil
		}
		send(turnFrame[E]{end: true, err: errors.Join(streamErr, waitErr)})
	}()
	r.s.EnginePID = cmd.Process.Pid
	turnID := fmt.Sprintf("turn-%d", time.Now().UnixNano())
	if err = r.localEvent("turn/start", id+" → "+turnID); err != nil {
		return err
	}
	r.liveTurn = turnID
	return r.begin(turnID)
}

// engineEvent feeds a synthesized app-server notification for the current turn to the runner.
func (r *runner) engineEvent(method string, params fields) error {
	params["threadId"] = r.s.Thread
	params["turnId"] = r.s.Turn
	raw, err := json.Marshal(fields{"method": method, "params": params})
	if err != nil {
		return err
	}
	_, err = r.read(frame{raw: raw})
	return err
}

func (s *turnSession[E]) consume(r *runner, f turnFrame[E]) error {
	if f.end {
		return s.finish(r, f.err)
	}
	e := f.event
	r.s.LastEvent = timeshim.Or(r.clock).Now().UTC()
	r.s.StallCount = 0
	r.dirty = true
	if s.owned == nil {
		// The CLI has started its helpers by its first event.
		s.recordOwned(r)
	}
	if id := s.engine.session(e); id != "" && id != r.s.Thread {
		if r.s.Thread != "" {
			return fmt.Errorf("unexpected session ID from %s", s.label)
		}
		r.s.Thread = id
		if err := r.save(); err != nil {
			return err
		}
	}
	return s.engine.event(r, e)
}

// finish completes the turn once its process and output have ended.
func (s *turnSession[E]) finish(r *runner, exitErr error) error {
	if err := s.join(); err != nil {
		return err
	}
	if err := s.reapOwned(r, s.interrupted || exitErr != nil); err != nil {
		return err
	}
	s.cmd = nil
	s.frames = nil
	r.s.EnginePID = 0
	o := s.engine.outcome(r, exitErr)
	status := "completed"
	switch {
	case s.interrupted:
		status = "interrupted"
	case o.failed:
		status = "failed"
		if o.text == "" {
			o.text = fmt.Sprintf("%s exited without a successful result (%v); see server.stderr.log", s.label, exitErr)
		}
	}
	t := fields{"id": r.s.Turn, "status": status}
	if status == "failed" {
		failure := fields{"message": o.text}
		if o.rateLimited {
			failure["rateLimited"] = true
		}
		t["error"] = failure
	} else {
		t["items"] = []fields{{"type": "agentMessage", "text": o.text}}
	}
	if err := recordTurnUsage(r, o); err != nil {
		return err
	}
	return r.engineEvent("turn/completed", fields{"turn": t})
}

// recordTurnUsage stores the usage an outcome reports.
func recordTurnUsage(r *runner, o turnOutcome) error {
	var usage json.RawMessage
	var err error
	switch {
	case o.total != nil:
		usage, err = setUsage(r.s.Usage, *o.total)
	case o.usage != nil:
		usage, err = addUsage(r.s.Usage, *o.usage)
	default:
		return nil
	}
	if err != nil {
		return err
	}
	r.s.Usage = usage
	r.trackUsage()
	r.usageTurn, r.usageGeneration = r.s.Turn, r.s.Generation
	return nil
}

// overrideEnv applies control entries (NAME=VALUE, or NAME to remove) over env.
func overrideEnv(env, control []string) []string {
	for _, entry := range control {
		key, _, set := strings.Cut(entry, "=")
		env = slices.DeleteFunc(env, func(e string) bool {
			k, _, _ := strings.Cut(e, "=")
			return k == key || runtime.GOOS == "windows" && strings.EqualFold(k, key)
		})
		if set {
			env = append(env, entry)
		}
	}
	return env
}

// fork creates the job's session once; the initial-fork receipt keeps a restarted runner
// from forking the source again.
func (s *turnSession[E]) fork(r *runner) error {
	var forked struct{ Thread string }
	err := r.forkOnce(&forked, func() (receiptRecord, error) {
		id, forkErr := s.engine.fork(r)
		answer, err := json.Marshal(fields{"thread": id})
		if err != nil {
			return receiptRecord{}, err
		}
		return r.localForkReceipt(answer, forkErr)
	})
	if err != nil {
		return err
	}
	if forked.Thread == "" {
		return fmt.Errorf("%s fork returned no session", s.label)
	}
	r.s.Thread = forked.Thread
	if err = r.save(); err != nil {
		return err
	}
	return r.localEvent("session/fork", r.c.ForkThread+" → "+forked.Thread)
}

// serveTurns runs an agent job on a per-turn CLI engine.
func serveTurns[E any](r *runner, label string, engine turnEngine[E]) (err error) {
	s := &turnSession[E]{engine: engine, label: label}
	r.turns = s
	defer func() {
		err = errors.Join(err, s.shutdown(r))
		if runtime.GOOS != "windows" && !r.closing.IsZero() {
			err = errors.Join(err, r.reclaim())
		}
	}()
	stop := r.startRuntime()
	defer stop()
	r.s.Generation++
	if err := r.recoverRPC(); err != nil {
		return err
	}
	if err := r.recoverInbox(turn{}); err != nil {
		return err
	}
	if r.active() {
		if err := r.finish(turn{ID: r.s.Turn, Status: "interrupted"}); err != nil {
			return err
		}
	}
	// A fork creates its session from the source now and waits for its first message.
	if r.c.ForkThread != "" && r.s.Thread == "" {
		if err := s.fork(r); err != nil {
			return err
		}
	}
	if r.s.Finished == 0 && r.c.ForkThread == "" {
		if err := r.input(r.c.Prompt, "initial", false); err != nil {
			return err
		}
	} else {
		r.releaseSlot()
		r.deriveState()
		r.idleSince = timeshim.Or(r.clock).Now()
		if err := r.save(); err != nil {
			return err
		}
	}
	tick := time.NewTicker(statePollInterval)
	defer tick.Stop()
	for {
		select {
		case <-r.ctx.Done():
			return r.ctx.Err()
		case f := <-s.frames:
			if err := s.consume(r, f); err != nil {
				return err
			}
		case <-tick.C:
			done, err := r.pollAgent()
			if done || err != nil {
				return err
			}
		}
	}
}
