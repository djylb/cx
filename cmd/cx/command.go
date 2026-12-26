package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/djylb/timeshim"
)

// The worker has no handles to the submitter's terminal or SSH pipes.
// processWait carries the outcome for normal exit. After a forced stop,
// receivers only need to know that the process has been reaped.
type processWait struct{ err error }

var startDetachedWorker = func(cmd *exec.Cmd) error {
	detachWorker(cmd)
	markServiceWorker(cmd)
	return cmd.Start()
}

func launchCommand(root, project, job, runID, directory string) (<-chan error, error) {
	exe, err := os.Executable()
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(exe, "_command", "--state", root, "--project", project, "--job", job, "--expect-run", runID, "--expect-dir", directory)
	if err = startDetachedWorker(cmd); err != nil {
		return nil, err
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	return done, nil
}

const (
	outputTailBytes     = 64 * 1024
	commandPollInterval = 50 * time.Millisecond
)

// The resolved executable path may come from a private env_file.
func hideResolvedCommandPath(err error, resolved, name string) error {
	if e, ok := errors.AsType[*os.PathError](err); ok && e.Path == resolved {
		return &os.PathError{Op: e.Op, Path: name, Err: e.Err}
	}
	if e, ok := errors.AsType[*exec.Error](err); ok && e.Name == resolved {
		return &exec.Error{Name: name, Err: e.Err}
	}
	return err
}

func (r *runner) publishOutputTail() error {
	f, length, err := openCommandOutput(r.dir, nil)
	if err != nil {
		return err
	}
	defer closeBestEffort(f)
	size := min(length, outputTailBytes)
	b, err := io.ReadAll(io.NewSectionReader(f, length-size, size))
	if err == nil && int64(len(b)) != size {
		err = io.ErrUnexpectedEOF
	}
	if err != nil {
		return err
	}
	if length > size {
		// The report keeps only the tail; say so, or callers mistake it for the whole output.
		b = append(fmt.Appendf(nil, "[cx: output is %d bytes; this report keeps the last %d. Read all of it with cx result JOB --log]\n", length, size), b...)
	}
	const turnID = "1"
	if err := r.publishTurnReport(turnID, b); err != nil {
		return err
	}
	r.s.Turn, r.s.LastCompleted = turnID, turnID
	return nil
}

func (r *runner) serveCommand() (err error) {
	var cmd *exec.Cmd
	search := !r.c.Shell && executableName(r.c.Argv[0])
	var abandoned bool
	// Publish terminal status only after output and progress are flushed.
	defer func() {
		r.s.CommandPID = 0
		r.s.PID = 0
		r.s.Finished = 1
		r.s.LastEvent = time.Now().UTC()
		if r.s.ExitCode != nil && *r.s.ExitCode != 0 {
			name := cmd.String()
			if search {
				name = strings.Join(cmd.Args, " ")
			}
			r.s.FailedCommand = &failedCommand{brief(r.c.secret.text(name)), *r.s.ExitCode}
		}
		if err != nil {
			r.s.Error = r.c.secret.text(err.Error())
			r.s.State = "failed"
		}
		if r.s.State == "done" {
			r.s.CompletedStatus = "completed"
		} else if r.s.CompletedStatus == "" {
			r.s.CompletedStatus = "failed"
		}
		if saveErr := r.saveTerminal(); saveErr != nil {
			err = errors.Join(err, saveErr)
			// The pane's stderr is not retained; leave the cause where status readers look.
			appendProgress(r.dir, "runner/error", r.c.secret.text(err.Error()))
		}
	}()
	r.log, err = openJobFile(filepath.Join(r.dir, "progress.log"), jobFileAppend)
	if err != nil {
		return err
	}
	defer closeBestEffort(r.log)
	out, err := openCommandOutputWriter(r.dir)
	if err != nil {
		return err
	}
	defer func() {
		_, sealErr := out.seal(r.dir, abandoned)
		if sealErr != nil {
			r.s.OutputDrain = "truncated"
		}
		err = errors.Join(err, sealErr, r.publishOutputTail())
	}()
	if err = r.checkCommandPrivilege(out); err != nil {
		return err
	}
	if r.c.Work != nil && r.c.Work.hasModuleContext() {
		r.modulePreamble()
	}
	if r.closeRequest != 0 {
		r.closeCompleted = true
		r.s.State, r.s.CompletedStatus = "failed", "interrupted"
		return r.note("command/stop", "interrupted before start")
	}
	if _, closing, closeErr := r.takeMarker("close"); closeErr != nil {
		return closeErr
	} else if closing {
		r.closeCompleted = true
		r.s.State, r.s.CompletedStatus = "failed", "interrupted"
		return r.note("command/stop", "interrupted before start")
	}
	if search {
		cmd = &exec.Cmd{Args: r.c.Argv}
	} else {
		cmd = commandArgv(r.c.Argv, r.c.Shell)
	}
	cmd.Dir = r.c.Dir
	// Files written here come back with the result, like a model job's artifacts/.
	artifacts, err := filepath.Abs(filepath.Join(r.c.Dir, "artifacts"))
	if err != nil {
		return err
	}
	r.c.mark(cmd, r.dir)
	cmd.Env = append(cmd.Env, "CX_ARTIFACTS="+artifacts)
	if search {
		name := cmd.Args[0]
		cmd.Path = resolveJobExecutable(name, cmd.Environ())
		if cmd.Path == "" {
			return &exec.Error{Name: name, Err: exec.ErrNotFound}
		}
	}
	output, _ := r.c.secret.output(cmd, out)
	cmd.Stdout, cmd.Stderr = output, output
	child, err := startManagedCommand(cmd, &r.c, false)
	if err != nil {
		if search {
			return hideResolvedCommandPath(err, cmd.Path, cmd.Args[0])
		}
		return err
	}
	finished := false
	defer func() {
		if !finished {
			outputErr := child.finish()
			abandoned = errors.Is(outputErr, errOutputTruncated)
			r.s.OutputDrain = managedOutputStatus(outputErr)
			err = errors.Join(err, outputErr)
		}
	}()
	stopRuntime := r.startRuntime()
	defer stopRuntime()
	r.s.State = "running"
	r.s.CommandPID = cmd.Process.Pid
	r.s.LastEvent = time.Now().UTC()
	if err = r.note("command/start", fmt.Sprintf("pid=%d", r.s.CommandPID)); err != nil {
		return err
	}
	if err = r.save(); err != nil {
		return err
	}
	clock := timeshim.Or(r.clock)
	lastOutput := clock.Now()
	var size int64
	// A command whose output is buffered (for example piped through tail)
	// still counts as active while its processes use CPU.
	var cpu cpuSample
	var cpuAt, quitAt time.Time
	poll := func() error {
		if end := out.length(); end != size {
			size = end
			lastOutput = clock.Now()
		}
		if r.c.Quiet > 0 && timeshim.Since(clock, cpuAt) >= r.c.Quiet/2 {
			if cur, ok := r.cpuSample(); ok {
				if cpu != nil && cpuActive(cpu, cur) && clock.Now().After(lastOutput) {
					lastOutput = clock.Now()
				}
				cpu = cur
			}
			cpuAt = clock.Now()
		}
		if _, ok, e := r.takeMarker("close"); e != nil {
			return e
		} else if ok {
			return errQueuedClose
		}
		// Once the dump was requested the verdict stands: the dump itself is output.
		if !quitAt.IsZero() {
			if timeshim.Since(clock, quitAt) < stallDumpGrace {
				return nil
			}
			return errStalled
		}
		if r.c.Quiet > 0 && timeshim.Since(clock, lastOutput) >= r.c.Quiet {
			r.s.Error = fmt.Sprintf("stalled: no output or CPU work for %s (--quiet-timeout %s)", timeshim.Since(clock, lastOutput).Round(time.Second), r.c.Quiet)
			if runtime.GOOS != "windows" {
				// Ask the processes to report where they are before they are
				// stopped: Go programs print every goroutine's stack on SIGQUIT.
				quitAt = clock.Now()
				_ = r.note("command/stall", r.s.Error+"; sending SIGQUIT")
				r.signalJobProcesses(quitSignal)
				return nil
			}
			return errStalled
		}
		return nil
	}
	waitErr, stopErr := child.wait(r.ctx, r.clock, poll)
	outputErr := child.finish()
	finished = true
	r.s.ExitCode = child.exitCode()
	r.s.OutputDrain = managedOutputStatus(outputErr)
	abandoned = errors.Is(outputErr, errOutputTruncated)
	if errors.Is(outputErr, errQueuedClose) {
		r.closeCompleted = true
	}
	if errors.Is(outputErr, errManagedReap) {
		defer func() { err = errors.Join(err, outputErr) }()
	}
	if stopErr == nil && !quitAt.IsZero() {
		// The command exited on SIGQUIT after the stall verdict.
		stopErr = errStalled
	}
	if stopErr == nil {
		if r.s.ExitCode == nil {
			return waitErr
		}
		// Windows ends the whole tree with the job object. Elsewhere a daemon in
		// its own process group would survive and keep the job's caches pinned.
		// The command's own result stands even if a leftover cannot be ended.
		if runtime.GOOS != "windows" {
			if reclaimErr := r.reclaim(); reclaimErr != nil {
				_ = r.note("process/reap", reclaimErr.Error())
			}
		}
		r.s.State = "done"
		if waitErr != nil {
			r.s.State = "failed"
			r.s.Error = r.c.secret.text(waitErr.Error())
		}
		return r.note("command/exit", fmt.Sprintf("exit_code=%d", *r.s.ExitCode))
	}
	// A stopped command can leave descendants in other process groups (tools such as
	// x/tools start "go list" with Setpgid). They still carry the run marker: reap them
	// all, so a stalled or timed-out job leaves nothing running.
	if runtime.GOOS != "windows" {
		if reclaimErr := r.reclaim(); reclaimErr != nil {
			return reclaimErr
		}
	}
	switch {
	case errors.Is(stopErr, context.DeadlineExceeded):
		r.s.State, r.s.CompletedStatus = "timeout", "timeout"
	case errors.Is(stopErr, errStalled):
		r.s.State, r.s.CompletedStatus = "stalled", "stalled"
	case errors.Is(stopErr, errQueuedClose), errors.Is(stopErr, context.Canceled):
		if errors.Is(stopErr, errQueuedClose) {
			r.closeCompleted = true
		}
		r.s.State, r.s.CompletedStatus = "failed", "interrupted"
	default:
		return stopErr
	}
	return r.note("command/exit", r.s.CompletedStatus)
}

var errReapDeadline = errors.New("process reap deadline")

// stallDumpGrace lets processes write their SIGQUIT dumps before a stalled
// command is stopped.
const stallDumpGrace = 10 * time.Second

// signalJobProcesses sends sig to every process of this run except the runner.
func (r *runner) signalJobProcesses(sig os.Signal) {
	for _, p := range r.inventory().Processes {
		if p.PID == os.Getpid() {
			continue
		}
		if proc, err := os.FindProcess(p.PID); err == nil && sameProcess(p.Start, processStart(p.PID)) {
			_ = proc.Signal(sig)
		}
	}
}

func waitProcess(cmd *exec.Cmd, limit time.Duration, clock timeshim.Clock) error {
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		return err
	case <-timeshim.After(timeshim.Or(clock), limit):
		return errReapDeadline
	}
}

func commandArgv(argv []string, shell bool) *exec.Cmd {
	if shell {
		return shellCommand(argv[0])
	}
	return exec.Command(argv[0], argv[1:]...)
}

type commandNotFound struct {
	name, host string
}

func (e commandNotFound) Error() string {
	message := fmt.Sprintf("command %s not found on %s", e.name, e.host)
	if runtime.GOOS == "windows" {
		message += "; use pwsh -c or cmd /c for shell commands"
	}
	return message
}

// checkCommandPath finds the command on the job's PATH. Its result is empty for
// a relative path, which only the job's directory can resolve.
func (c *config) checkCommandPath(root string, p hostProfile) (string, error) {
	if c.Shell || !executableName(c.Argv[0]) && !filepath.IsAbs(c.Argv[0]) {
		return "", nil
	}
	path := shimPath(os.Getenv("PATH"))
	env, err := p.readEnvFile(root, path)
	if err != nil {
		return "", err
	}
	c.localEnv = append(c.localEnv, "PATH="+path)
	for key, value := range env {
		c.localEnv = append(c.localEnv, key+"="+value)
	}
	cmd := &exec.Cmd{Dir: c.Dir}
	c.mark(cmd, "")
	found := ""
	if filepath.IsAbs(c.Argv[0]) {
		found = jobExecutable(c.Argv[0], jobEnvValue(cmd.Environ(), "PATHEXT"))
	} else {
		found = resolveJobExecutable(c.Argv[0], cmd.Environ())
	}
	if found != "" {
		return found, nil
	}
	host := c.Host
	if host == "" {
		host, _ = os.Hostname()
		if host == "" {
			host = "local"
		}
	}
	return "", commandNotFound{name: c.Argv[0], host: host}
}

func resolveJobExecutable(name string, env []string) string {
	path, _ := lookupJobPath(name, jobEnvValue(env, "PATH"), jobEnvValue(env, "PATHEXT"))
	return path
}

func executableName(name string) bool {
	return name != "" && name != "." && name != ".." &&
		filepath.Base(name) == name && filepath.VolumeName(name) == "" && !strings.ContainsRune(name, 0)
}

func jobEnvValue(env []string, name string) string {
	for _, entry := range env {
		key, value, _ := strings.Cut(entry, "=")
		if key == name || runtime.GOOS == "windows" && strings.EqualFold(key, name) {
			return value
		}
	}
	return ""
}

// Search the child's PATH without changing the runner's process environment.
func lookupJobPath(name, path, extensions string) (string, int) {
	for i, dir := range filepath.SplitList(path) {
		// Require an explicit path when running a program from the job directory.
		if !filepath.IsAbs(dir) {
			continue
		}
		if candidate := jobExecutable(filepath.Join(dir, name), extensions); candidate != "" {
			return candidate, i + 1
		}
	}
	return "", 0
}

// Auxiliary commands have no job of their own. Their processes are scoped
// to a separate group so stopping a check cannot stop the agent engine.
func runBoundedCommand(ctx context.Context, clock timeshim.Clock, limit time.Duration, cmd *exec.Cmd, poll func() error, config *config) (int64, error) {
	clock = timeshim.Or(clock)
	ctx, cancel := timeshim.WithTimeout(ctx, clock, limit)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return -1, err
	}
	child, err := startManagedCommand(cmd, config, true)
	if err != nil {
		return -1, err
	}
	waitErr, stopErr := child.wait(ctx, clock, poll)
	err = errors.Join(waitErr, stopErr, child.finish())
	if errors.Is(stopErr, context.DeadlineExceeded) {
		return 124, err
	}
	if stopErr == nil {
		if code := child.exitCode(); code != nil {
			return *code, err
		}
	}
	return -1, err
}

type commandTail []byte

func (t *commandTail) Write(p []byte) (int, error) {
	if len(p) >= outputTailBytes {
		*t = append((*t)[:0], p[len(p)-outputTailBytes:]...)
	} else {
		if discard := len(*t) + len(p) - outputTailBytes; discard > 0 {
			*t = append((*t)[:0], (*t)[discard:]...)
		}
		*t = append(*t, p...)
	}
	return len(p), nil
}
