package main

import (
	"testing"

	"golang.org/x/sys/unix"
)

func scanTestProcess(t *testing.T, pid int, run string) process {
	t.Helper()
	k, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	if err != nil {
		t.Fatal(err)
	}
	return scanProcess(k, run)
}
