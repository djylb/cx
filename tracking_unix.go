//go:build linux || darwin

package main

import (
	"bytes"
	"os"
	"strings"
	"syscall"
)

func reclaimTrackedJob(_ string) error { return nil }

func marked(env []byte, run string) bool {
	if run == "" {
		return false
	}
	key := "CXRUN_RUN="
	if strings.ContainsRune(run, '/') {
		key = "CXRUN_PROCESS_SCOPE="
	}
	want := []byte(key + run)
	for len(env) > 0 {
		entry, rest, _ := bytes.Cut(env, []byte{0})
		if bytes.Equal(entry, want) {
			return true
		}
		env = rest
	}
	return false
}
func unixSignal(force bool) syscall.Signal {
	if force {
		return syscall.SIGKILL
	}
	return syscall.SIGTERM
}

// signalIdentity signals pid only while it is still the process that started at start.
func signalIdentity(pid int, start uint64, force bool) error {
	if !sameProcess(start, processStart(pid)) {
		return nil
	}
	return syscall.Kill(pid, unixSignal(force))
}

// quitSignal asks a process to dump its state; Go programs print all goroutine stacks.
var quitSignal os.Signal = syscall.SIGQUIT
