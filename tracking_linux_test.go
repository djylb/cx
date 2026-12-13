package main

import (
	"os"
	"testing"
	"time"
)

func TestProcStatReadsCPU(t *testing.T) {
	before := procStat(os.Getpid()).cpu
	// Spin until the kernel has charged at least two ticks to this process.
	for end := time.Now().Add(30 * time.Second); procStat(os.Getpid()).cpu < before+20*time.Millisecond; {
		if time.Now().After(end) {
			t.Fatalf("process CPU time stayed at %v", procStat(os.Getpid()).cpu)
		}
	}
}
