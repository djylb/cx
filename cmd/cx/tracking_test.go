package main

import (
	"os"
	"os/exec"
	"runtime"
	"testing"
	"time"
)

// A process that was signalled and lost its run marker still counts until the kernel
// has released it: on macOS the marker disappears some milliseconds earlier.
func TestSignalledProcessCountsUntilGone(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows reaps through job objects")
	}
	self := processIdentity{os.Getpid(), processStart(os.Getpid())}
	if !self.exiting(time.Now(), time.Minute) {
		t.Fatal("a process that is still present was reported gone")
	}
	if self.exiting(time.Now().Add(-time.Hour), time.Minute) {
		t.Fatal("waited for an unmarked process past the grace")
	}
	cmd := exec.Command(pythonExe, "-c", "input()")
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	child := processIdentity{cmd.Process.Pid, processStart(cmd.Process.Pid)}
	closeBestEffort(in)
	_ = cmd.Wait()
	if child.start == 0 || child.exiting(time.Now(), time.Minute) {
		t.Fatalf("exited process %+v still counts", child)
	}
}
