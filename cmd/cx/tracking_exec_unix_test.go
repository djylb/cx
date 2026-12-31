//go:build unix

package main

import (
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

const reexecEnv = "CX_TEST_REEXEC_UNTIL"

// A process started with reexecEnv replaces itself until that time.
func init() {
	until, err := strconv.ParseInt(os.Getenv(reexecEnv), 10, 64)
	if err != nil {
		return
	}
	if exe, exeErr := os.Executable(); exeErr == nil && time.Now().Unix() < until {
		_ = unix.Exec(exe, os.Args, os.Environ())
	}
	os.Exit(0)
}

func TestScanRecognizesProcessDuringExec(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	const run = "reexec"
	cmd := exec.Command(exe)
	// A long environment takes several reads, and exec can cut them short.
	cmd.Env = append(os.Environ(), "CX_TEST_PADDING="+strings.Repeat("x", 16<<10), "CXRUN_RUN="+run, reexecEnv+"="+strconv.FormatInt(time.Now().Add(time.Minute).Unix(), 10))
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		_ = cmd.Wait() // killed by the reap below
		close(done)
	}()
	samples, caught, missed := 0, 0, 0
	for begun := time.Now(); time.Since(begun) < 2*time.Second; samples++ {
		switch p := scanTestProcess(t, cmd.Process.Pid, run); {
		case p.execing:
			caught++
		case !p.Marked:
			missed++ // possible only when one exec directly follows another
		}
	}
	t.Logf("%d samples, %d during exec, %d missed", samples, caught, missed)
	if missed*4 > caught {
		t.Errorf("%d samples: %d recognized during exec, %d taken for an unrelated process", samples, caught, missed)
	}
	// Reaping starts at a random point of the exec cycle and must still end it.
	reapErr := reapManagedProcesses(run)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		_ = cmd.Process.Kill()
		<-done
		t.Error("reap left the process running")
	}
	if reapErr != nil {
		t.Error(reapErr)
	}
}
