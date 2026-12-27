package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
)

func commandFixture(args []string) int {
	switch args[0] {
	case "windows-token":
		elevated, err := commandTokenElevated()
		if err != nil {
			return 2
		}
		fmt.Println(elevated)
		return 0
	case "package-cache-env":
		if err := json.NewEncoder(os.Stdout).Encode(packageCacheFixtureEnv()); err != nil {
			return 2
		}
		return 0
	case "argv":
		if _, err := fmt.Fprint(os.Stdout, args[1]); err != nil {
			return 2
		}
		if _, err := fmt.Fprint(os.Stderr, args[2]); err != nil {
			return 2
		}
		return 37
	case "silent":
		time.Sleep(fixtureLimit)
	case "artifacts":
		if !filepath.IsAbs(os.Getenv("CX_ARTIFACTS")) {
			return 2
		}
		if err := os.MkdirAll(os.Getenv("CX_ARTIFACTS"), 0700); err != nil {
			return 2
		}
		if err := os.WriteFile(filepath.Join(os.Getenv("CX_ARTIFACTS"), "race.json"), []byte("{}"), 0600); err != nil {
			return 2
		}
		return 0
	case "after-parent":
		ctx, cancel := context.WithTimeout(context.Background(), fixtureLimit)
		defer cancel()
		if err := awaitFixtureFile(ctx, "parent-gone"); err != nil {
			return 2
		}
		if _, err := fmt.Print("survived"); err != nil {
			return 2
		}
		return 0
	case "detached-parent":
		child := exec.Command(os.Args[0], "fixture-command", "spawn-sleep")
		if len(args) > 2 && args[2] == "unmarked" {
			child.Env = slices.DeleteFunc(child.Environ(), func(entry string) bool {
				name, _, _ := strings.Cut(entry, "=")
				return strings.EqualFold(name, "CXRUN_RUN")
			})
		}
		if err := child.Run(); err != nil {
			return 2
		}
		if len(args) > 1 {
			switch args[1] {
			case "exit":
				return 0
			case "gated":
				ctx, cancel := context.WithTimeout(context.Background(), fixtureLimit)
				defer cancel()
				if err := awaitFixtureFile(ctx, "allow-exit"); err != nil {
					return 2
				}
				return 0
			}
		}
		time.Sleep(fixtureLimit)
	case "sleep":
		time.Sleep(fixtureLimit)
		return 0
	case "silent-group-child":
		// Like GNU timeout: a child in its own process group, then no output.
		child := exec.Command(os.Args[0], "fixture-command", "sleep")
		if runtime.GOOS == "linux" {
			child = exec.Command("/bin/sleep", "120")
		}
		ownGroup(child)
		if err := child.Start(); err != nil {
			return 2
		}
		if err := writeJSON("sleep.json", process{PID: child.Process.Pid, Start: processStart(child.Process.Pid)}); err != nil {
			return 2
		}
		time.Sleep(fixtureLimit)
	case "spawn-sleep":
		child := exec.Command(os.Args[0], "fixture-command", "sleep")
		if runtime.GOOS == "linux" {
			child = exec.Command("/bin/sleep", "120")
		}
		detachWorker(child)
		if err := child.Start(); err != nil {
			return 2
		}
		if err := writeJSON("sleep.json", process{PID: child.Process.Pid, Start: processStart(child.Process.Pid)}); err != nil {
			return 2
		}
		return 0
	case "cache-parent":
		if err := launchCacheFixture(); err != nil {
			diagnosticf("%v\n", err)
			return 2
		}
		return 0
	case "cache-child":
		if err := useCacheFixture(); err != nil {
			diagnosticf("%v\n", err)
			return 2
		}
		return 0
	case "tree":
		exe, err := os.Executable()
		if err != nil {
			return 2
		}
		child := exec.Command(exe, "fixture-command", "grandchild")
		child.Stdout = os.Stdout
		child.Stderr = os.Stderr
		if err = child.Run(); err != nil {
			return 2
		}
	case "grandchild":
		signal.Ignore(syscall.SIGTERM)
		held, err := lockPath("grandchild.lock", os.O_CREATE)
		if err != nil || held == nil {
			return 2
		}
		defer func() { _ = held.Close() }()
		if err := writeJSON("grandchild.json", os.Getpid()); err != nil {
			return 2
		}
		if _, err := fmt.Println("grandchild ready"); err != nil {
			return 2
		}
		time.Sleep(fixtureLimit)
	}
	return 2
}

type commandHarness struct {
	ctx             context.Context
	t               *testing.T
	root, work, exe string
}

func commands(t *testing.T) *commandHarness {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	initFixtureState(t, root)
	t.Setenv("CXRUN_STATE", root)
	setTestHost(t, root, map[string]int{"agent": 1, "test": 1}, "")
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	work := t.TempDir()
	joinFixtureWorkers(t, root)
	ctx, cancel := fixtureContext(t)
	t.Cleanup(cancel)
	return &commandHarness{root: root, work: work, exe: exe, ctx: ctx, t: t}
}

// running blocks until job owns its slot (start returns before admission, so queue-order tests need this).
func (h *commandHarness) running(job string) {
	h.t.Helper()
	_, err := awaitFixtureStatus(h.ctx, filepath.Join(h.root, "p", job), func(s status) bool { return s.State == "running" })
	if err != nil {
		h.t.Fatalf("%s never started: %v", job, err)
	}
}

func (h *commandHarness) cli(rc int, args ...string) string {
	h.t.Helper()
	cmd := exec.CommandContext(h.ctx, h.exe, append([]string{"node"}, args...)...)
	b, err := cmd.CombinedOutput()
	if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != rc {
		h.t.Fatalf("%v: %s: %v", args, b, err)
	}
	return string(b)
}
func (h *commandHarness) start(id string, opts []string, helper ...string) {
	h.t.Helper()
	args := []string{"start", "--project", "p", "--job", id, "--dir", h.work, "--cmd"}
	args = append(args, opts...)
	args = append(args, "--", h.exe, "fixture-command")
	h.cli(0, append(args, helper...)...)
}
func (h *commandHarness) status(id string) status {
	h.t.Helper()
	var s status
	if err := loadJobStatusInto(filepath.Join(h.root, "p", id), &s); err != nil {
		h.t.Fatal(err)
	}
	return s
}

func TestWrappedCommandStartErrorsHideResolvedPath(t *testing.T) {
	const name = "fixture-tool"
	resolved := filepath.Join(t.TempDir(), name)
	for _, cause := range []error{
		&os.PathError{Op: "start", Path: resolved, Err: os.ErrPermission},
		&exec.Error{Name: resolved, Err: os.ErrPermission},
	} {
		wrapped := fmt.Errorf("launch: %w", cause)
		got := hideResolvedCommandPath(wrapped, resolved, name)
		if !errors.Is(got, os.ErrPermission) || strings.Contains(got.Error(), resolved) || !strings.Contains(got.Error(), name) {
			t.Fatalf("unexpected diagnostic for %T: %v", cause, got)
		}
		if other := hideResolvedCommandPath(wrapped, resolved+".other", name); !errors.Is(other, wrapped) || other.Error() != wrapped.Error() {
			t.Fatalf("unrelated %T was changed: %v", cause, other)
		}
	}
}

func TestCommandArgvExitAndLog(t *testing.T) {
	h := commands(t)
	// A saturated Codex class must not delay a test command.
	g, err := registryLock(h.ctx, h.root)
	if err != nil {
		t.Fatal(err)
	}
	if closeErr := g.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
	held, err := lockPath(filepath.Join(h.root, ".admit", "slot-0.lock"), os.O_CREATE)
	if err != nil || held == nil {
		t.Fatal(err)
	}
	defer func() { _ = held.Close() }()
	h.start("args", []string{"--session", "suite"}, "argv", "a $b * ;", "tail")
	if out := h.cli(1, "wait", "--job", "p/args"); !strings.Contains(out, "exit_code=37") {
		t.Fatal(out)
	}
	s := h.status("args")
	if s.ExitCode == nil || *s.ExitCode != 37 || s.State != "failed" || s.Session != "suite" {
		t.Fatal(s)
	}
	want := "a $b * ;tail"
	if got := h.cli(10, "log", "--job", "p/args", "2"); got != want[2:] {
		t.Fatal(got)
	}
	if got := h.cli(0, "tail", "--job", "p/args"); got != want {
		t.Fatal(got)
	}
	b, err := readTurnReport(t.Context(), filepath.Join(h.root, "p", "args"), "1")
	if err != nil || string(b) != want {
		t.Fatal(string(b), err)
	}
}
func TestCommandAfterSubmitterExits(t *testing.T) {
	h := commands(t)
	h.start("detach", []string{"--timeout", "2m", "--dedup-key", "receipt"}, "after-parent")
	// cli has waited for the actual submitter to exit and for its stdout/stderr EOF.
	if runtime.GOOS != "windows" {
		barrier, err := lockPath(os.Getenv(fixtureWorkerLock), 0)
		if barrier != nil {
			closeBestEffort(barrier)
		}
		if err != nil || barrier != nil {
			t.Fatalf("detached worker must still hold the fixture lease: %v", err)
		}
	}
	if out := h.cli(124, "wait", "--job", "p/detach", "--timeout", "80ms"); !strings.Contains(out, "wait_timeout=true") {
		t.Fatal(out)
	}
	if err := os.WriteFile(filepath.Join(h.work, "parent-gone"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	h.cli(0, "wait", "--job", "p/detach")
	if out := h.cli(10, "log", "--job", "p/detach"); out != "survived" {
		t.Fatal(out)
	}
	h.cli(0, "clean", "--job", "p/detach")
	out := h.cli(7, "start", "--job", "p/dup", "--cmd", "--dedup-key", "receipt", "--", h.exe)
	var s status
	if err := json.Unmarshal([]byte(out), &s); err != nil || s.Job != "detach" {
		t.Fatal(out, err)
	}
}
func TestCommandArtifactsDir(t *testing.T) {
	h := commands(t)
	h.start("art", nil, "artifacts")
	h.cli(0, "wait", "--job", "p/art")
	if _, err := os.Stat(filepath.Join(h.work, "artifacts", "race.json")); err != nil {
		t.Fatal(err)
	}
}

func TestCommandQuietWatchdog(t *testing.T) {
	h := commands(t)
	advance := h.clockJob("quiet")
	h.start("quiet", []string{"--quiet-timeout", "250ms"}, "silent")
	advance(commandPollInterval, 250*time.Millisecond)
	if out := h.cli(3, "wait", "--job", "p/quiet"); !strings.Contains(out, "status=stalled") {
		t.Fatal(out)
	}
}

func TestCleanDoesNotWaitForPostRunScan(t *testing.T) {
	h := commands(t)
	h.start("teardown", nil, "after-parent")
	h.running("teardown")
	path, err := cacheLockPath(h.root, cacheScanLock)
	if err != nil {
		t.Fatal(err)
	}
	scan, err := transferLock(h.ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer closeBestEffort(scan)
	if err = os.WriteFile(filepath.Join(h.work, "parent-gone"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	h.cli(0, "wait", "--job", "p/teardown")

	// The job has published its result and its post-run scan is waiting for the host
	// scan lock. That wait no longer holds job ownership, so clean proceeds.
	h.cli(0, "clean-job", "p/teardown")
	if err := scan.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCloseReapsGrandchildAfterTimeout(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("fixture ignores POSIX TERM")
	}
	h := commands(t)
	advance := h.clockJob("tree")
	h.start("tree", []string{"--timeout", "2s"}, "tree")
	if err := awaitFixtureFile(h.ctx, filepath.Join(h.work, "grandchild.json")); err != nil {
		t.Fatal(err)
	}
	var pid int
	if err := readJSON(filepath.Join(h.work, "grandchild.json"), &pid); err != nil || pid <= 0 {
		t.Fatalf("grandchild PID: %d, %v", pid, err)
	}
	p, err := os.FindProcess(pid)
	if err != nil {
		t.Fatal(err)
	}
	lockPathname := filepath.Join(h.work, "grandchild.lock")
	t.Cleanup(func() {
		defer func() { _ = p.Release() }()
		lock, lockErr := lockPath(lockPathname, 0)
		if lockErr == nil && lock == nil {
			_ = p.Kill()
		}
		if lock != nil {
			closeBestEffort(lock)
		}
	})
	if waitErr := awaitFixtureCondition(h.ctx, func() (bool, error) {
		var log strings.Builder
		dir := filepath.Join(h.root, "p", "tree")
		readErr := writeJobLog(&log, dir, 0, status{Engine: "cmd"}, nil)
		return strings.Contains(log.String(), "grandchild ready\n"), readErr
	}); waitErr != nil {
		t.Fatal(waitErr)
	}
	advance(2*time.Second, 2*time.Second)
	if out := h.cli(4, "wait", "--job", "p/tree"); !strings.Contains(out, "status=timeout") {
		t.Fatal(out)
	}
	if got := h.cli(10, "log", "--job", "p/tree"); got != "grandchild ready\n" {
		t.Fatal(got)
	}
	h.cli(0, "close", "--job", "p/tree")
	f, err := lockPath(lockPathname, 0)
	if err != nil || f == nil {
		t.Fatal("grandchild still holds lock", err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCommandClassQueueAndClose(t *testing.T) {
	h := commands(t)
	h.start("holder", nil, "after-parent")
	h.running("holder") // start returns before admission: holder must own the only slot first
	h.start("queued", nil, "silent")
	if s := h.status("queued"); s.State != "queued" || s.CommandPID != 0 {
		t.Fatal(s)
	}
	h.cli(0, "close", "--job", "p/queued")
	h.cli(1, "wait", "--job", "p/queued")
	h.cli(0, "close", "--job", "p/holder")
	h.cli(1, "wait", "--job", "p/holder")
	for _, name := range []string{"queued", "holder"} {
		in, err := readInboxState(filepath.Join(h.root, "p", name))
		if err != nil || in.acks[1].Result != "delivered" {
			t.Fatalf("%s did not acknowledge the completed close: %+v (%v)", name, in, err)
		}
	}
}
func TestCommandQueueDeadline(t *testing.T) {
	h := commands(t)
	pool := filepath.Join(h.root, ".admit", "classes", testSlotClass)
	if err := os.MkdirAll(pool, 0700); err != nil {
		t.Fatal(err)
	}
	slot, err := lockPath(filepath.Join(pool, "slot-0.lock"), os.O_CREATE)
	if err != nil || slot == nil {
		t.Fatalf("hold admission slot: %v", err)
	}
	defer closeBestEffort(slot)
	advance := h.clockJob("deadline")
	h.start("deadline", []string{"--queue-timeout", "300ms"}, "silent")
	advance(300*time.Millisecond, 300*time.Millisecond)
	if out := h.cli(4, "wait", "--job", "p/deadline"); !strings.Contains(out, "status=queue_timeout") {
		t.Fatal(out)
	}
	if s := h.status("deadline"); s.State != "queue_timeout" || s.ExitCode != nil {
		t.Fatal(s)
	}
}
func TestExplicitCommandShell(t *testing.T) {
	h := commands(t)
	script := "printf 'from shell'"
	if runtime.GOOS == "windows" {
		script = "echo from shell"
	}
	h.cli(0, "start", "--job", "p/shell", "--dir", h.work, "--cmd-shell", "--", script)
	h.cli(0, "wait", "--job", "p/shell")
	if got := strings.TrimSpace(h.cli(10, "log", "--job", "p/shell")); got != "from shell" {
		t.Fatal(got)
	}
}

func TestWindowsCommandExitCode(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("Windows unsigned 32-bit process exit code")
	}
	h := commands(t)
	h.cli(0, "start", "--job", "p/win", "--cmd-shell", "--", "exit /b -1073741819")
	if out := h.cli(1, "wait", "--job", "p/win"); !strings.Contains(out, "exit_code=3221225477") {
		t.Fatal(out)
	}
}

func TestCommandRuntimeStartsAfterAdmission(t *testing.T) {
	h := commands(t)
	h.start("holder", nil, "after-parent")
	h.running("holder") // start returns before admission: holder must own the only slot first
	advance := h.clockJob("late")
	h.start("late", []string{"--timeout", "500ms"}, "argv", "late", " start")
	advance(0, time.Second)
	if s := h.status("late"); s.State != "queued" || s.CommandPID != 0 {
		t.Fatal(s)
	}
	if err := os.WriteFile(filepath.Join(h.work, "parent-gone"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if out := h.cli(1, "wait", "--job", "p/late"); !strings.Contains(out, "exit_code=37") {
		t.Fatal(out)
	}
}

func TestCommandAdmitNowSkipsTheQueue(t *testing.T) {
	h := commands(t)
	h.start("holder", nil, "after-parent")
	h.running("holder")
	h.start("eager", []string{"--now"}, "silent")
	h.running("eager")
	h.start("queued", nil, "silent")
	if s := h.status("queued"); s.State != "queued" {
		t.Fatal(s)
	}
	h.cli(0, "admit", "--job", "p/queued")
	h.running("queued")
	for _, name := range []string{"queued", "eager", "holder"} {
		h.cli(0, "close", "--job", "p/"+name)
		h.cli(1, "wait", "--job", "p/"+name)
	}
}

func TestDiskQueueReason(t *testing.T) {
	const gb = 1_000_000_000
	floor := admittedDiskFloor
	admittedDiskFloor = 5 * gb
	t.Cleanup(func() { admittedDiskFloor = floor })
	for _, tc := range []struct {
		free, minimum uint64
		plain, waived bool // whether the disk lets the job start
	}{
		{free: 30 * gb, minimum: 20 * gb, plain: true, waived: true},
		{free: 11 * gb, minimum: 20 * gb, waived: true},
		{free: 5 * gb, minimum: 20 * gb, waived: true},
		{free: 5*gb - 1, minimum: 20 * gb},
		{free: 2 * gb, minimum: gb, plain: true, waived: true},
		{free: 0, minimum: 0, plain: true, waived: true},
	} {
		d := diskStatus{free: tc.free, minimum: tc.minimum}
		if d.queueReason(false) == "" != tc.plain || d.queueReason(true) == "" != tc.waived {
			t.Errorf("free %d, minimum %d: %q, admitted %q", tc.free, tc.minimum, d.queueReason(false), d.queueReason(true))
		}
	}
	if d := (diskStatus{err: errors.New("fixture")}); d.queueReason(true) == "" {
		t.Error("unknown free space was waived")
	}
}

func TestAdmitWaivesTheDiskMinimum(t *testing.T) {
	h := commands(t)
	host, err := readHostConfig(h.root)
	if err != nil {
		t.Fatal(err)
	}
	minimum := uint64(math.MaxUint64)
	host.MinFreeBytes = &minimum
	if err := writeJSON(filepath.Join(h.root, hostConfigName), host); err != nil {
		t.Fatal(err)
	}
	// --now alone keeps to the minimum.
	h.start("low", []string{"--now"}, "silent")
	low := func(s status) bool { return s.State == "queued" && strings.Contains(s.QueueReason, "min_free_bytes") }
	if _, err := awaitFixtureStatus(h.ctx, filepath.Join(h.root, "p", "low"), low); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CX_TEST_ADMITTED_FLOOR", "18446744073709551615")
	if out := h.cli(1, "admit", "--job", "p/low"); !strings.Contains(out, "cannot admit") {
		t.Fatalf("admit below the floor: %s", out)
	}
	t.Setenv("CX_TEST_ADMITTED_FLOOR", "")
	h.cli(0, "admit", "--job", "p/low")
	h.running("low")
	// Below the minimum, the runner reclaims caches after the job; skip that here.
	setTestHost(t, h.root, nil, "")
	h.cli(0, "close", "--job", "p/low")
	h.cli(1, "wait", "--job", "p/low")
}

func TestAdmitRequiresAQueuedJob(t *testing.T) {
	h := commands(t)
	h.start("running", nil, "after-parent")
	h.running("running")
	if out := h.cli(1, "admit", "--job", "p/running"); !strings.Contains(out, "not queued") {
		t.Fatalf("admit of a running job: %s", out)
	}
	h.cli(0, "close", "--job", "p/running")
	h.cli(1, "wait", "--job", "p/running")
}

func TestControllerRejectsMissingCommandBeforeRegistration(t *testing.T) {
	f := newControllerFixture(t)
	const missing = "cx-fixture-missing-command"
	want := "command " + missing + " not found on "
	_, diagnostic := cliStreams(t, 1, nil, f.cx, "exec", "local", "--tag", "missing-exec", "--", missing)
	if !strings.Contains(diagnostic, want) {
		t.Fatalf("exec diagnostic = %q", diagnostic)
	}
	source := filepath.Join(f.home, "source")
	snapWriteTest(t, filepath.Join(source, "README"), "fixture\n")
	cliOutput(t, 0, nil, "git", "-C", source, "init", "--quiet")
	cliOutput(t, 0, nil, "git", "-C", source, "add", "README")
	cliOutput(t, 0, nil, "git", "-C", source, "-c", "user.name=fixture", "-c", "user.email=fixture@invalid", "commit", "-qm", "fixture")
	_, diagnostic = cliStreams(t, 1, nil, f.cx, "run", "local", source, "missing-run", "--cmd", "--", missing)
	if !strings.Contains(diagnostic, want+"local") {
		t.Fatalf("run diagnostic = %q", diagnostic)
	}
	for _, tag := range []string{"missing-exec", "missing-run"} {
		dir := filepath.Join(os.Getenv("CXRUN_STATE"), "p", tag)
		if _, _, err := loadJobStatus(dir); !errors.Is(err, errNotRegistered) {
			t.Fatalf("%s registered a job: %v", tag, err)
		}
	}
	cliOutput(t, 0, nil, f.cx, "exec", "local", "--tag", "valid-exec", "--wait", "--", "true")
}
