package main

import (
	"os"
	"testing"
	"time"
)

func TestParsePSTime(t *testing.T) {
	for in, want := range map[string]time.Duration{
		"0:01.50":    1500 * time.Millisecond,
		"12:03.00":   12*time.Minute + 3*time.Second,
		"2:00:00.00": 2 * time.Hour,
		"1-01:00:00": 25 * time.Hour,
	} {
		if got, err := parsePSTime(in); err != nil || got != want {
			t.Errorf("parsePSTime(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	if _, err := parsePSTime("bad"); err == nil {
		t.Error("parsePSTime accepted a malformed time")
	}
}

func TestFillCPUReadsOwnProcess(t *testing.T) {
	ps := []process{{PID: os.Getpid()}}
	for end := time.Now().Add(30 * time.Second); ps[0].cpu < 20*time.Millisecond; {
		if err := fillCPU(ps); err != nil {
			t.Fatal(err)
		}
		if time.Now().After(end) {
			t.Fatalf("process CPU time stayed at %v", ps[0].cpu)
		}
	}
}
