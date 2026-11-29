//go:build !windows

package main

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func opencodeHelperGone(t *testing.T, record string) {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(record, "helper"))
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil {
		t.Fatal(err)
	}
	if err = syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
		_ = syscall.Kill(pid, syscall.SIGKILL)
		t.Fatalf("detached helper %d survived the turn: %v", pid, err)
	}
}

func awaitFile(t *testing.T, h *testRuns, path string) {
	t.Helper()
	for {
		if _, err := os.Stat(path); err == nil {
			return
		}
		if err := pause(h.ctx, 20*time.Millisecond); err != nil {
			t.Fatal(err)
		}
	}
}

func TestOpencodeInterruptReapsDetachedHelpers(t *testing.T) {
	h, record := opencodeRuns(t)
	t.Setenv("FIXTURE_HOLD", "1")
	h.withClock("held")
	done := h.start("held", "--engine", "opencode", "--model", "anthropic/fixture")
	awaitFile(t, h, filepath.Join(record, "helper"))
	h.await("held", func(s status) bool { return s.TurnStatus == "inProgress" && s.Thread == "ses_main" })
	if err := h.ctl("interrupt", "held"); err != nil {
		t.Fatal(err)
	}
	s := h.await("held", func(s status) bool { return s.CompletedStatus == "interrupted" && s.State == "waiting" })
	opencodeHelperGone(t, record)
	// The interrupted turn keeps the usage its finished step reported.
	if u := readUsage(s.Usage); u == nil || *u.Total.Cost != 1.25 {
		t.Fatalf("usage: %s", s.Usage)
	}
	if err := h.idleExit("held", done, func(s status) bool { return s.State == "waiting" }); err != nil {
		t.Fatal(err)
	}
}

func TestOpencodeRunnerStopKeepsUsage(t *testing.T) {
	h, record := opencodeRuns(t)
	t.Setenv("FIXTURE_HOLD", "1")
	if err := os.WriteFile(filepath.Join(record, "api-fail"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	clock := h.withClock("limit")
	done := h.start("limit", "--engine", "opencode", "--model", "anthropic/fixture", "--turn-timeout", "1m")
	awaitFile(t, h, filepath.Join(record, "helper"))
	h.await("limit", func(s status) bool { return s.TurnStatus == "inProgress" && s.Thread == "ses_main" })
	clock.Advance(2 * time.Minute)
	if err := <-done; err == nil || !strings.Contains(err.Error(), "exceeded") {
		t.Fatalf("turn limit: %v", err)
	}
	s := h.await("limit", func(s status) bool { return isTerminal(s.State) })
	opencodeHelperGone(t, record)
	if u := readUsage(s.Usage); u == nil || *u.Total.Cost != 0.25 || !u.Total.Partial {
		t.Fatalf("the finished step's usage was lost: %+v %s", s, s.Usage)
	}
}
