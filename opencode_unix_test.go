//go:build !windows

package main

import (
	"bytes"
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

// Subagent sessions are not streamed; their update times keep the watchdog from treating
// a busy turn as stalled, and the watchdog still escalates once they stop moving.
func TestOpencodeSubagentActivityIsProgress(t *testing.T) {
	h, record := opencodeRuns(t)
	t.Setenv("FIXTURE_HOLD", "1")
	clock := h.withClock("busy")
	done := h.start("busy", "--engine", "opencode", "--model", "anthropic/fixture", "--stall", "1s")
	awaitFile(t, h, filepath.Join(record, "helper"))
	h.await("busy", func(s status) bool { return s.TurnStatus == "inProgress" && s.Thread == "ses_main" })
	seen := clock.Now().Add(1500 * time.Millisecond).Truncate(time.Millisecond)
	if err := os.WriteFile(filepath.Join(record, "child-updated"), []byte(strconv.FormatInt(seen.UnixMilli(), 10)), 0600); err != nil {
		t.Fatal(err)
	}
	clock.Advance(2 * time.Second)
	// A held step can still be in flight and land after the advance, moving LastEvent later.
	h.await("busy", func(s status) bool { return !s.LastEvent.Before(seen) && s.StallCount == 0 })
	clock.Advance(2 * time.Second)
	h.await("busy", func(s status) bool { return s.StallCount == 1 })
	// The queued stall nudge starts a follow-up turn; let that one finish.
	t.Setenv("FIXTURE_HOLD", "")
	if err := h.ctl("interrupt", "busy"); err != nil {
		t.Fatal(err)
	}
	h.await("busy", func(s status) bool { return s.State == "waiting" })
	opencodeHelperGone(t, record)
	if err := h.idleExit("busy", done, func(s status) bool { return s.State == "waiting" }); err != nil {
		t.Fatal(err)
	}
}

// Job-tool asks are answered by cx itself, so an engine without RPC still takes the answer.
func TestOpencodeAnswersJobToolAsk(t *testing.T) {
	h, record := opencodeRuns(t)
	t.Setenv("FIXTURE_HOLD", "1")
	h.withClock("asking")
	done := h.start("asking", "--engine", "opencode", "--model", "anthropic/fixture")
	awaitFile(t, h, filepath.Join(record, "helper"))
	h.await("asking", func(s status) bool { return s.TurnStatus == "inProgress" && s.Thread == "ses_main" })
	answered := make(chan string, 1)
	go func() {
		in := strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"ask","arguments":{"question":"choose","blocking":true,"timeout":120}}}`)
		var out bytes.Buffer
		if err := serveToolsFor(h.ctx, filepath.Join(h.root, "asking"), "", in, &out); err != nil {
			answered <- err.Error()
			return
		}
		answered <- out.String()
	}()
	h.await("asking", func(s status) bool { return s.State == "waiting_input" && s.InputKind == agentAsk })
	if err := h.ctl("requests", "asking"); err != nil {
		t.Fatal(err)
	}
	if err := h.ctl("say", "asking", "--request", "ask-1", "blue"); err != nil {
		t.Fatal(err)
	}
	select {
	case s := <-answered:
		if !strings.Contains(s, "blue") {
			t.Fatal(s)
		}
	case <-h.ctx.Done():
		t.Fatal("ask stayed blocked")
	}
	t.Setenv("FIXTURE_HOLD", "")
	if err := h.ctl("interrupt", "asking"); err != nil {
		t.Fatal(err)
	}
	h.await("asking", func(s status) bool { return s.State == "waiting" })
	opencodeHelperGone(t, record)
	if err := h.idleExit("asking", done, func(s status) bool { return s.State == "waiting" }); err != nil {
		t.Fatal(err)
	}
}
