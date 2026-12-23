package main

import (
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

func TestResubmitReplacesAbandonedRegistration(t *testing.T) {
	f := newControllerFixture(t)
	// A registration that wrote its request but never created a status record,
	// as a job closed before it started leaves behind.
	work := filepath.Join(os.Getenv("CXRUN_STATE"), ".work", "p", "again")
	if err := os.MkdirAll(work, 0700); err != nil {
		t.Fatal(err)
	}
	if err := snapImmutable(filepath.Join(work, "request.json"), []byte(`{"id":"p/again","stale":true}`)); err != nil {
		t.Fatal(err)
	}
	src := filepath.Join(t.TempDir(), "src")
	snapWriteTest(t, filepath.Join(src, "fixture"), "snapshot")
	cliOutput(t, 0, nil, "git", "-C", src, "init", "-q")
	cliOutput(t, 0, nil, "git", "-C", src, "add", "--all")
	cliOutput(t, 0, nil, "git", "-C", src, "-c", "user.name=fixture", "-c", "user.email=fixture@invalid", "commit", "-qm", "base")
	cliOutput(t, 0, nil, f.cx, "run", "local", src, "again", "--project", "p", "--sync", "--cmd", "--", "true")
}

func TestCommandJobsRunAtLowerPriority(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows uses the job object's priority class")
	}
	f := newControllerFixture(t)
	out := cliOutput(t, 0, nil, f.cx, "exec", "local", "--project", "p", "--tag", "nice", "--wait", "--", "sh", "-c", "ps -o nice= -p $$")
	if got := strings.TrimSpace(string(out)); !strings.HasSuffix(got, strconv.Itoa(jobNice)) {
		t.Fatalf("job niceness = %q, want %d", got, jobNice)
	}
}

func TestResubmitRanJobExplainsReuse(t *testing.T) {
	f := newControllerFixture(t)
	src := filepath.Join(t.TempDir(), "src")
	snapWriteTest(t, filepath.Join(src, "a"), "a")
	cliOutput(t, 0, nil, f.cx, "run", "local", src, "ran", "--project", "p", "--sync", "--cmd", "--", "true")
	cliOutput(t, 0, nil, f.cx, "result", "local:p/ran", "--wait", "--timeout", "2m")
	_, diag := cliStreams(t, 2, nil, f.cx, "run", "local", src, "ran", "--project", "p", "--cmd", "--", "false")
	if !strings.Contains(diag, "already submitted with different input") || !strings.Contains(diag, "cx clean local:p/ran") {
		t.Fatalf("resubmit diagnostic: %s", diag)
	}
}

func TestLaunchFailureReadsOnlyThisLaunch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "launch.log")
	earlier := "earlier launch\n"
	if err := os.WriteFile(path, []byte(earlier+"cxrun: no space left\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if got := launchFailure(path, int64(len(earlier))); got != "cxrun: no space left" {
		t.Fatalf("launch failure = %q", got)
	}
	if got := launchFailure(path, 1<<20); got != "" {
		t.Fatalf("failure without output = %q", got)
	}
}

func TestCommandLeavesNoBackgroundProcess(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Windows ends the tree with the job object; macOS hides the environment of system programs such as sleep")
	}
	f := newControllerFixture(t)
	// Monitor mode puts the background process in its own process group.
	out := cliOutput(t, 0, nil, f.cx, "exec", "local", "--project", "p", "--tag", "daemon", "--wait", "--",
		"bash", "-c", "set -m; sleep 300 >/dev/null 2>&1 </dev/null & echo $!")
	pid, err := strconv.Atoi(strings.TrimSpace(string(out)))
	if err != nil {
		t.Fatalf("no process ID in %q", out)
	}
	if processStart(pid) != 0 {
		t.Fatalf("background process %d outlived its job", pid)
	}
}
