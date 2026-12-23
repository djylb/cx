//go:build darwin || linux

package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func waitFixtureProcess(ctx context.Context, p process) error {
	return awaitFixtureCondition(ctx, func() (bool, error) {
		return !sameProcess(p.Start, processStart(p.PID)), nil
	})
}

func TestDetachedCommandIgnoresHangup(t *testing.T) {
	h := commands(t)
	h.start("hup", []string{"--timeout", "2m"}, "after-parent")
	s := h.status("hup")
	group, err := syscall.Getpgid(s.PID)
	if err != nil || group != s.PID {
		t.Fatalf("worker pid=%d group=%d err=%v", s.PID, group, err)
	}
	if err = syscall.Kill(s.PID, syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(h.work, "parent-gone"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	h.cli(0, "wait", "--job", "p/hup")
}

func TestDetachedSleepLifecycle(t *testing.T) {
	for _, op := range []string{"exit", "active-close"} {
		t.Run(op, func(t *testing.T) {
			name := "detached"
			h := commands(t)
			active := op == "active-close"
			if active {
				h.start(name, nil, "detached-parent")
			} else {
				h.start(name, nil, "detached-parent", "exit")
				h.cli(0, "wait", "--job", "p/"+name)
			}
			var child process
			childFile := filepath.Join(h.work, "sleep.json")
			if err := awaitFixtureFile(h.ctx, childFile); err != nil {
				t.Fatal("sleep did not start", err)
			}
			if err := readJSON(childFile, &child); err != nil {
				t.Fatal(err)
			}
			if child.Start == 0 {
				t.Fatal("missing sleep creation time")
			}
			t.Cleanup(func() {
				if sameProcess(child.Start, processStart(child.PID)) {
					_ = syscall.Kill(child.PID, syscall.SIGKILL)
				}
			})
			if !active {
				// A command that exits normally leaves nothing behind either.
				if sameProcess(child.Start, processStart(child.PID)) {
					t.Fatal("sleep outlived its command")
				}
				return
			}
			listed := func() bool {
				t.Helper()
				var v inventory
				b := h.cli(0, "ps", "--project", "p", "--job", name)
				if err := json.Unmarshal([]byte(b), &v); err != nil {
					t.Fatal(err)
				}
				for _, p := range v.Processes {
					if p.PID == child.PID && p.Start == child.Start && !p.InTree {
						return true
					}
				}
				return false
			}
			if err := awaitFixtureCondition(h.ctx, func() (bool, error) {
				return listed(), nil
			}); err != nil {
				t.Fatal("detached sleep missing before close", err)
			}
			h.cli(0, "close", "--job", "p/"+name)
			h.cli(1, "wait", "--job", "p/"+name)
			if sameProcess(child.Start, processStart(child.PID)) {
				t.Fatal("sleep survived close")
			}
		})
	}
}
func TestReusedPIDSkipsSignal(t *testing.T) {
	cmd := shellCommand("exec /bin/sleep 5")
	cmd.Dir = t.TempDir()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	identity := process{PID: cmd.Process.Pid, Start: processStart(cmd.Process.Pid) + 1}
	if err := signalMember(identity, true, ""); !errors.Is(err, os.ErrProcessDone) {
		t.Fatal(err)
	}
	identity.Start = processStart(cmd.Process.Pid)
	if err := signalMember(identity, true, "different-run"); err == nil {
		t.Fatal("unmarked process accepted")
	}
	if err := cmd.Process.Signal(syscall.Signal(0)); err != nil {
		t.Fatal(err)
	}
}

// A stalled command must not leave descendants that moved to another process group.
func TestStalledCommandReapsOtherGroups(t *testing.T) {
	h := commands(t)
	advance := h.clockJob("grouped")
	h.start("grouped", []string{"--quiet-timeout", "250ms"}, "silent-group-child")
	childFile := filepath.Join(h.work, "sleep.json")
	if err := awaitFixtureFile(h.ctx, childFile); err != nil {
		t.Fatal("child did not start", err)
	}
	var child process
	if err := readJSON(childFile, &child); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if sameProcess(child.Start, processStart(child.PID)) {
			_ = syscall.Kill(child.PID, syscall.SIGKILL)
		}
	})
	advance(commandPollInterval, 250*time.Millisecond)
	if out := h.cli(3, "wait", "--job", "p/grouped"); !strings.Contains(out, "status=stalled") {
		t.Fatal(out)
	}
	if sameProcess(child.Start, processStart(child.PID)) {
		t.Fatal("child in another process group survived the stall")
	}
}

// A stalled command gets SIGQUIT first, so a Go program prints its goroutine
// stacks into the job log, and the verdict states the silence and the limit.
func TestStalledCommandDumpsStacks(t *testing.T) {
	h := commands(t)
	advance := h.clockJob("dump")
	h.start("dump", []string{"--quiet-timeout", "250ms"}, "silent")
	advance(commandPollInterval, 250*time.Millisecond)
	if out := h.cli(3, "wait", "--job", "p/dump"); !strings.Contains(out, "status=stalled") {
		t.Fatal(out)
	}
	log, err := os.ReadFile(filepath.Join(h.root, "p", "dump", "output.log"))
	if err != nil || !strings.Contains(string(log), "goroutine ") {
		t.Fatalf("no goroutine dump in output: %v\n%s", err, log)
	}
	if s := h.status("dump"); !strings.Contains(s.Error, "--quiet-timeout 250ms") {
		t.Fatalf("stall error %q", s.Error)
	}
}
