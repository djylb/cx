package main

import (
	"testing"
	"time"
)

func TestCPUActive(t *testing.T) {
	a, b := [2]uint64{1, 10}, [2]uint64{2, 20}
	prev := cpuSample{a: 5 * time.Second, b: time.Second}
	for _, c := range []struct {
		name string
		cur  cpuSample
		want bool
	}{
		{"idle", cpuSample{a: 5*time.Second + 100*time.Millisecond, b: time.Second}, false},
		{"busy", cpuSample{a: 5*time.Second + 600*time.Millisecond, b: time.Second + 500*time.Millisecond}, true},
		{"new process", cpuSample{a: 5 * time.Second, [2]uint64{3, 30}: 0}, true},
		{"reused pid", cpuSample{{1, 11}: 0}, true},
		{"exited", cpuSample{a: 5 * time.Second}, false},
	} {
		if got := cpuActive(prev, c.cur); got != c.want {
			t.Errorf("%s: cpuActive = %v, want %v", c.name, got, c.want)
		}
	}
}
