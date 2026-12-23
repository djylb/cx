//go:build !windows

package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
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

func TestOpencodeReadsParentMessagesDuringTurn(t *testing.T) {
	f := newControllerFixture(t)
	h, record := opencodeRuns(t)
	const id = "p/midturn"
	t.Setenv("FIXTURE_HOLD", "1")
	h.withClock(id)
	done := h.start(id, "--engine", "opencode", "--model", "anthropic/fixture", "--job-tools")
	awaitFile(t, h, filepath.Join(record, "helper"))
	h.await(id, func(s status) bool { return s.TurnStatus == "inProgress" && s.Thread == "ses_main" })
	tool := func(name, args string) ([]byte, error) {
		cmd := exec.CommandContext(h.ctx, f.cx, "node", "mcp-tools", "--job", id)
		cmd.Stdin = strings.NewReader(fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":%q,"arguments":%s}}`, name, args) + "\n")
		return cmd.CombinedOutput()
	}
	decode := func(b []byte) string {
		t.Helper()
		var msg struct {
			Result struct {
				Content []struct{ Text string }
				IsError bool
			}
		}
		if err := json.Unmarshal(b, &msg); err != nil || msg.Result.IsError || len(msg.Result.Content) != 1 {
			t.Fatalf("tool output %q: %v", b, err)
		}
		return msg.Result.Content[0].Text
	}
	if asked, err := tool("ask", `{"question":"choose"}`); err != nil || !strings.Contains(decode(asked), `"request_id":"ask-1"`) {
		t.Fatalf("ask: %s %v", asked, err)
	}
	const job = "local:" + id
	plain := strings.TrimSpace(string(cliOutput(t, 0, nil, f.cx, "say", job, "hello")))
	for range 2 {
		cliOutput(t, 0, nil, f.cx, "say", job, "--request", "ask-1", "--op-id", "answer", "blue")
	}
	if asked, err := tool("ask", `{"question":"send a file"}`); err != nil || !strings.Contains(decode(asked), `"request_id":"ask-2"`) {
		t.Fatalf("ask: %s %v", asked, err)
	}
	var ask agentMail
	out := cliOutput(t, 0, nil, f.cx, "outbox", job, "--since", "1")
	if err := json.Unmarshal(out, &ask); err != nil || ask.Request != "ask-2" || ask.Generation == 0 {
		t.Fatalf("outbox ask %s: %v", out, err)
	}
	path := filepath.Join(f.home, "handoff.txt")
	const fileText = "turn handoff\nsecond line\n"
	snapWriteTest(t, path, fileText)
	expected := strconv.FormatUint(ask.Generation, 10)
	other := strconv.FormatUint(ask.Generation+1, 10)
	_, mismatch := cliStreams(t, 1, nil, f.cx, "say", job, "--request", ask.Request, "--generation", other, "@"+path)
	if !strings.Contains(mismatch, "--generation "+other+" does not match outbox generation "+expected) {
		t.Fatalf("generation mismatch diagnostic: %s", mismatch)
	}
	_, unsupported := cliStreams(t, 1, nil, f.cx, "say", job, "--request", ask.Request, "--answers", "{}", "@"+path)
	if !strings.Contains(unsupported, "Remove --answers") {
		t.Fatalf("unsupported reply options diagnostic: %s", unsupported)
	}
	for range 2 {
		cliOutput(t, 0, nil, f.cx, "say", job, "--request", ask.Request, "--generation", expected, "--op-id", "file-answer", "@"+path)
	}
	_, diagnostic := cliStreams(t, 1, nil, f.cx, "say", job, "--request", "ask-999", "unknown")
	if !strings.Contains(diagnostic, "no matching pending request") {
		t.Fatal(diagnostic)
	}
	type read struct {
		body []byte
		err  error
	}
	reads := make(chan read, 2)
	for range cap(reads) {
		go func() {
			b, err := tool("inbox", "{}")
			reads <- read{b, err}
		}()
	}
	var delivered map[string]json.RawMessage
	for range cap(reads) {
		r := <-reads
		if r.err != nil {
			t.Fatalf("inbox: %s %v", r.body, r.err)
		}
		var result map[string]json.RawMessage
		if err := json.Unmarshal([]byte(decode(r.body)), &result); err != nil {
			t.Fatal(err)
		}
		if len(result) != 0 {
			if delivered != nil {
				t.Fatalf("two readers received messages: %v and %v", delivered, result)
			}
			delivered = result
		}
	}
	var answer, fileAnswer inboxMessage
	if err := json.Unmarshal(delivered["answer"], &answer); err != nil || len(delivered) != 3 ||
		string(delivered[plain]) != `"hello"` || answer.Text != "blue" || answer.InReplyTo != "ask-1" {
		t.Fatalf("inbox messages %v, reply %+v: %v", delivered, answer, err)
	}
	if err := json.Unmarshal(delivered["file-answer"], &fileAnswer); err != nil || fileAnswer.Text != fileText || fileAnswer.InReplyTo != ask.Request {
		t.Fatalf("file reply %+v: %v", fileAnswer, err)
	}
	for _, name := range []string{plain, "answer", "file-answer"} {
		h.awaitRecord(id, func(row stateRecord) bool {
			var ack inboxAck
			return row.Kind == "inbox_ack" && json.Unmarshal(row.Value, &ack) == nil && ack.ID == name && ack.Result == agentReadResult
		})
	}
	t.Setenv("FIXTURE_HOLD", "")
	if err := h.ctl("interrupt", id); err != nil {
		t.Fatal(err)
	}
	if err := h.idleExit(id, done, func(s status) bool { return s.State == "waiting" && s.Finished == 1 }); err != nil {
		t.Fatal(err)
	}
	runs, err := os.ReadFile(filepath.Join(record, "runs-ses_main"))
	if err != nil || strings.TrimSpace(string(runs)) != "1" {
		t.Fatalf("engine ran %q turns: %v", runs, err)
	}
}
