//go:build windows

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/windows"
)

func TestWindowsJobPathUsesPayloadExtensions(t *testing.T) {
	first, second := t.TempDir(), t.TempDir()
	for _, path := range []string{filepath.Join(first, "tool.XB"), filepath.Join(first, "tool.exe"), filepath.Join(second, "tool.XA")} {
		if err := os.WriteFile(path, nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATHEXT", ".EXE")
	file, err := parseEnvFile("Path=" + first + ";" + second + "\npathext=.XA;.XB\nPATH=${Path}\n")
	if err != nil {
		t.Fatal(err)
	}
	if path, index := lookupJobPath("tool", file["PATH"], file["PATHEXT"]); !strings.EqualFold(path, filepath.Join(first, "tool.XB")) || index != 1 {
		t.Fatalf("lookup = %q at %d with PATH %q and PATHEXT %q", path, index, file["PATH"], file["PATHEXT"])
	}
	if path, _ := lookupJobPath("tool", ".;", ".EXE"); path != "" {
		t.Fatalf("relative PATH matched %q", path)
	}
}

func TestWindowsCommandRejectsMissingExecutable(t *testing.T) {
	h := commands(t)
	out := h.cli(1, "start", "--job", "p/missing", "--dir", h.work, "--job-host", "win", "--cmd",
		"--env", "PATH="+h.work, "--", "bash", "-c", "exit 0")
	if !strings.Contains(out, "command bash not found on win; use pwsh -c or cmd /c") {
		t.Fatalf("missing executable diagnostic: %s", out)
	}
	if _, _, err := loadJobStatus(filepath.Join(h.root, "p", "missing")); !errors.Is(err, errNotRegistered) {
		t.Fatalf("registered a job with a missing executable: %v", err)
	}
}

func TestWindowsCommandUsesJobPath(t *testing.T) {
	h := commands(t)
	tool := strings.TrimSuffix(filepath.Base(h.exe), filepath.Ext(h.exe))
	h.cli(0, "start", "--job", "p/lookup", "--dir", h.work, "--cmd",
		"--env", "Path="+h.work, "--env", "PATH="+filepath.Dir(h.exe),
		"--env", "PathExt=.EXE", "--", tool, "--version")
	h.cli(0, "wait", "--job", "p/lookup")
	if got := strings.TrimSpace(h.cli(0, "tail", "--job", "p/lookup")); got != "fixture-engine" {
		t.Fatalf("job PATH resolved %q: %q", tool, got)
	}
}

func TestWindowsCloseContinuesAfterObserverExits(t *testing.T) {
	h := commands(t)
	const job = "p/delayed"
	const request = "close-after-result"
	h.start("delayed", nil, "after-parent")
	h.running("delayed")
	if err := os.WriteFile(filepath.Join(h.work, "parent-gone"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	h.cli(0, "wait", "--job", job)
	// Stand in for a runner that has published its result but not finished teardown.
	ownerDir := filepath.Join(h.root, "p", "delayed")
	scan, err := openJobFile(filepath.Join(ownerDir, "owner.lock"), jobFileLockExisting)
	if err != nil {
		t.Fatal(err)
	}
	defer closeBestEffort(scan)
	if err = awaitFixtureCondition(h.ctx, func() (bool, error) { return tryAcquireJobOwner(h.ctx, ownerDir, scan) }); err != nil {
		t.Fatal(err)
	}
	h.cli(124, "close", "--job", job, "--cmd-id", request, "--timeout", "100ms")
	if err = scan.Close(); err != nil {
		t.Fatal(err)
	}
	op, err := newCloseOperation(h.root, filepath.Join(h.root, "p", "delayed"), request)
	if err != nil {
		t.Fatal(err)
	}
	// Wait without issuing another close. The first node process has exited.
	if err = awaitFixtureFile(h.ctx, filepath.Join(op.slot, "receipt.json")); err != nil {
		t.Fatal(err)
	}
	var view closeView
	out := h.cli(0, "close", "--job", job, "--cmd-id", request, "--json")
	if err = json.Unmarshal([]byte(out), &view); err != nil {
		t.Fatal(err)
	}
	if view.ID != request || view.Status != "done" || !view.Terminal || view.Cleanup != "complete" {
		t.Fatalf("unexpected close receipt: %s", out)
	}
	if got := h.cli(0, "tail", "--job", job); got != "survived" {
		t.Fatalf("closed job output: %q", got)
	}
}

func waitFixtureProcess(ctx context.Context, p process) error {
	if p.PID <= 0 || p.Start == 0 {
		return fmt.Errorf("missing process identity: %+v", p)
	}
	h, err := windows.OpenProcess(windows.SYNCHRONIZE|windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(p.PID))
	if errors.Is(err, windows.ERROR_INVALID_PARAMETER) {
		return nil // The original PID is gone.
	}
	if err != nil {
		return err
	}
	defer func() { _ = windows.CloseHandle(h) }()
	start := handleStart(h)
	if start == 0 {
		return errors.New("cannot read process creation time")
	}
	if start != p.Start {
		return nil // The PID was reused.
	}
	return awaitFixtureCondition(ctx, func() (bool, error) {
		got, err := windows.WaitForSingleObject(h, 0)
		return got == windows.WAIT_OBJECT_0, err
	})
}

func TestAppServerInOwnedJobObject(t *testing.T) {
	root, work, _ := runnerFixture(t)
	s, err := openServer(config{Dir: work}, root, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = s.tree.cleanup()
		close(s.stop)
		closeBestEffort(s.in)
		_ = waitProcess(s.cmd, fixtureLimit, nil)
	}()
	if s.tree.job == 0 || !inJob(s.tree.process, s.tree.job) {
		t.Fatal("app-server outside owned job")
	}
}

func TestWindowsReapsUnmarkedGrandchild(t *testing.T) {
	for _, stop := range []string{"foreground-exit", "close", "runner-killed"} {
		t.Run(stop, func(t *testing.T) {
			h := commands(t)
			h.start("tree", nil, "detached-parent", "gated", "unmarked")
			path := filepath.Join(h.work, "sleep.json")
			if err := awaitFixtureFile(h.ctx, path); err != nil {
				t.Fatal(err)
			}
			var child process
			if err := readJSON(path, &child); err != nil {
				t.Fatal(err)
			}
			childHandle := fixtureProcessHandle(t, child, windows.PROCESS_QUERY_INFORMATION|windows.PROCESS_VM_READ|windows.PROCESS_TERMINATE)
			defer func() { _ = windows.TerminateProcess(childHandle, 1) }()
			run := h.status("tree")
			if marked, err := hasRun(childHandle, run.RunID); err != nil || marked {
				t.Fatalf("grandchild marker = %t, %v", marked, err)
			}
			job, err := openTrackedJob(run.RunID, jobQuery)
			if err != nil {
				t.Fatal(err)
			}
			member := inJob(childHandle, job)
			if stop == "runner-killed" {
				// Exercise the kernel's last-handle cleanup without invoking
				// any terminal status projection or explicit reclaim.
				_ = windows.CloseHandle(job)
			} else {
				// An independent observer holds the job open through teardown.
				defer func() { _ = windows.CloseHandle(job) }()
			}
			if !member {
				t.Fatal("grandchild was outside the job")
			}
			switch stop {
			case "foreground-exit":
				if err := os.WriteFile(filepath.Join(h.work, "allow-exit"), nil, 0600); err != nil {
					t.Fatal(err)
				}
				h.cli(0, "wait", "--job", "p/tree")
			case "close":
				h.cli(0, "close", "--job", "p/tree")
			case "runner-killed":
				workerHandle := fixtureProcessHandle(t, process{PID: run.PID, Start: run.RunnerStart}, windows.PROCESS_TERMINATE)
				if err := windows.TerminateProcess(workerHandle, 1); err != nil {
					t.Fatal(err)
				}
			}
			var waitMS uint32
			if stop == "runner-killed" {
				waitMS = 5000
			}
			if got, err := windows.WaitForSingleObject(childHandle, waitMS); err != nil || got != windows.WAIT_OBJECT_0 {
				t.Fatalf("grandchild %d survived %s: wait=%d, %v", child.PID, stop, got, err)
			}
			if stop == "runner-killed" {
				h.cli(5, "wait", "--job", "p/tree")
			}
		})
	}
}

func fixtureProcessHandle(t *testing.T, p process, access uint32) windows.Handle {
	t.Helper()
	h, err := windows.OpenProcess(access|windows.PROCESS_QUERY_LIMITED_INFORMATION|windows.SYNCHRONIZE, false, uint32(p.PID))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = windows.CloseHandle(h) })
	if !sameProcess(p.Start, handleStart(h)) {
		t.Fatalf("process identity changed: PID %d", p.PID)
	}
	return h
}

func TestWindowsManagedAuxiliaryReapsGrandchild(t *testing.T) {
	ctx, cancel := fixtureContext(t)
	defer cancel()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	cmd := exec.Command(exe, "fixture-command", "detached-parent", "gated", "unmarked")
	cmd.Dir = dir
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	child, err := startManagedCommand(cmd, nil, true)
	if err != nil {
		t.Fatal(err)
	}
	finished := false
	defer func() {
		if !finished {
			_ = child.finish()
		}
	}()
	if err = awaitFixtureFile(ctx, filepath.Join(dir, "sleep.json")); err != nil {
		t.Fatal(err)
	}
	var p process
	if err = readJSON(filepath.Join(dir, "sleep.json"), &p); err != nil {
		t.Fatal(err)
	}
	handle := fixtureProcessHandle(t, p, windows.PROCESS_QUERY_INFORMATION|windows.SYNCHRONIZE)
	if !inJob(handle, child.tree.job) {
		t.Fatal("auxiliary descendant outside its Job Object")
	}
	stopping, stop := context.WithCancel(ctx)
	stop()
	_, stopped := child.wait(stopping, nil, nil)
	err = child.finish()
	finished = true
	if !errors.Is(stopped, context.Canceled) || err != nil {
		t.Fatalf("managed cancellation: %v, teardown: %v", stopped, err)
	}
	if state, waitErr := windows.WaitForSingleObject(handle, 0); state != windows.WAIT_OBJECT_0 || waitErr != nil {
		t.Fatalf("auxiliary descendant still active: %d (%v)", state, waitErr)
	}
}
