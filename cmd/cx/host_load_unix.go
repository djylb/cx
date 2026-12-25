//go:build !windows

package main

import (
	"os"
	"strings"
)

// cpuTimes returns the busy and total time of all CPUs since boot, on systems
// with /proc.
func cpuTimes() (busy, total uint64, ok bool) {
	b, err := os.ReadFile("/proc/stat")
	if err != nil {
		return 0, 0, false
	}
	line, _, _ := strings.Cut(string(b), "\n")
	return parseCPUTimes(line)
}

func windowsFacts() fields { return nil }
