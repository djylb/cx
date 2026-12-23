package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const compactTestMessage = "0000000000000000001-0000000000000000.msg"

func TestSayWaitsForCompactTurn(t *testing.T) {
	for _, tc := range []struct {
		name, terminal, outcome string
		events                  []string
	}{
		{"accepted before turn start", "fixture/compact-end", "completed", nil},
		{"started", "fixture/compact-end", "completed", []string{"fixture/compact-begin"}},
		{"item completed before turn end", "fixture/compact-end", "completed", []string{"fixture/compact-begin", "fixture/compact-item-completed"}},
		{"compaction failed", "fixture/compact-failed", "failed", []string{"fixture/compact-begin"}},
		{"terminal error only", "fixture/compact-error", "failed", []string{"fixture/compact-begin"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newRuns(t, "compact")
			done := h.start("job")
			h.await("job", func(s status) bool { return s.LastCompleted == "first" })
			if err := h.ctl("compact", "job", "--op-id", "shrink"); err != nil {
				t.Fatal(err)
			}
			for _, method := range tc.events {
				if err := h.ctl("rpc", "job", method); err != nil {
					t.Fatal(err)
				}
			}
			if err := h.ctl("rpc", "job", "fixture/complete"); err != nil {
				t.Fatal(err)
			}
			t.Setenv("CXRUN_MSG_NAME", compactTestMessage)
			if err := h.ctl("say", "job", "second round"); err != nil {
				t.Fatal(err)
			}
			// The runner processes one RPC per poll, then attempts to deliver
			// messages. The second RPC proves it has polled since say.
			for range 2 {
				if err := h.ctl("rpc", "job", "fixture/noop"); err != nil {
					t.Fatal(err)
				}
			}
			dir := filepath.Join(h.root, "job")
			in, err := scanInbox(dir)
			if err != nil {
				t.Fatal(err)
			}
			seq := in.first[compactTestMessage]
			_, claimed := in.claims[seq]
			if seq == 0 || claimed || in.acks[seq].Result != "" {
				t.Fatalf("message did not stay queued: seq=%d claim=%+v ack=%+v", seq, in.claims[seq], in.acks[seq])
			}
			if len(tc.events) == 0 {
				if err = h.ctl("rpc", "job", "fixture/compact-begin"); err != nil {
					t.Fatal(err)
				}
			}
			if err = h.ctl("rpc", "job", tc.terminal); err != nil {
				t.Fatal(err)
			}
			s := h.await("job", func(s status) bool { return s.LastCompleted == "second" || s.State == "failed" })
			if s.LastCompleted != "second" || s.Finished != 2 {
				t.Fatalf("follow-up did not finish: %+v", s)
			}
			if err = h.ctl("rpc", "job", "fixture/noop"); err != nil {
				t.Fatal(err)
			}
			in, err = scanInbox(dir)
			if err != nil {
				t.Fatal(err)
			}
			if got := in.receipts["shrink"].Status; got != "accepted" {
				t.Fatalf("compact receipt reported %q, want accepted", got)
			}
			if got := in.acks[seq].Result; got != "delivered" {
				t.Fatalf("message acknowledgement = %q", got)
			}
			log, err := os.ReadFile(filepath.Join(dir, "progress.log"))
			if err != nil {
				t.Fatal(err)
			}
			before, after := strings.Index(string(log), "\tcompact/completed\tshrink compact "+tc.outcome), strings.Index(string(log), "\tturn/start\t"+compactTestMessage+" → second")
			if before < 0 || after < before {
				t.Fatalf("expected compact outcome before next turn:\n%s", log)
			}
			report, err := readTurnReport(h.ctx, dir, "first")
			if err != nil || string(report) != "STATUS: DONE first" {
				t.Fatalf("first report = %q, %v", report, err)
			}
			if ref, err := findTurnReport(dir, "compact"); err != nil || ref.Turn != "" {
				t.Fatalf("compaction published a work report: %+v, %v", ref, err)
			}
			if err := h.ctl("close", "job"); err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestSayAfterCompactInterruption(t *testing.T) {
	for _, action := range []string{"close-before-start", "close-active", "disconnect", "expired", "reject", "steer-rejected"} {
		t.Run(action, func(t *testing.T) {
			mode := "compact"
			if action == "reject" {
				mode = "compact-rejected"
			}
			h := newRuns(t, mode)
			if action == "disconnect" {
				t.Setenv("FIXTURE_COMPACT_REPLAY", "1")
			}
			clock := h.withClock("job")
			done := h.start("job", "--max-restarts", "1", "--turn-timeout", "1m")
			h.await("job", func(s status) bool { return s.LastCompleted == "first" })
			if action == "steer-rejected" {
				// Simulate a compaction initiated outside the tracked request.
				if err := h.ctl("rpc", "job", "fixture/compact-begin"); err != nil {
					t.Fatal(err)
				}
			} else if err := h.ctl("compact", "job", "--op-id", "shrink"); (err != nil) != (action == "reject") {
				t.Fatalf("compact: %v", err)
			}
			if action == "disconnect" || action == "close-active" {
				if err := h.ctl("rpc", "job", "fixture/compact-begin"); err != nil {
					t.Fatal(err)
				}
			}
			t.Setenv("CXRUN_MSG_NAME", compactTestMessage)
			if err := h.ctl("say", "job", "second round"); err != nil {
				t.Fatal(err)
			}
			wantAck := "delivered"
			switch action {
			case "close-before-start", "close-active":
				wantAck = "withdrawn"
			case "disconnect":
				if err := h.ctl("rpc", "job", "fixture/disconnect"); err == nil {
					t.Fatal("disconnect returned a successful receipt")
				}
			case "expired":
				clock.Advance(time.Minute + time.Second)
			case "steer-rejected":
				// A second poll confirms the explicit rejection has released
				// the claim before the provider finishes that compact turn.
				for range 2 {
					if err := h.ctl("rpc", "job", "fixture/noop"); err != nil {
						t.Fatal(err)
					}
				}
				if err := h.ctl("rpc", "job", "fixture/compact-end"); err != nil {
					t.Fatal(err)
				}
			}
			if wantAck != "withdrawn" {
				s := h.await("job", func(s status) bool { return s.LastCompleted == "second" || s.State == "failed" })
				restarted := action == "disconnect" || action == "expired"
				if s.LastCompleted != "second" || restarted && s.Generation != 2 {
					t.Fatalf("follow-up did not finish: %+v", s)
				}
				if restarted && s.Finished != 2 {
					t.Fatalf("restart registered a compact turn as work: %+v", s)
				}
			}
			if err := h.ctl("close", "job"); err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if wantAck == "withdrawn" {
				s := h.await("job", func(s status) bool { return s.State == "done" })
				if s.LastCompleted != "first" || s.CompletedStatus != "completed" || s.Finished != 1 {
					t.Fatalf("close changed the work result: %+v", s)
				}
			}
			in, err := scanInbox(filepath.Join(h.root, "job"))
			if err != nil {
				t.Fatal(err)
			}
			if got := in.acks[in.first[compactTestMessage]].Result; got != wantAck {
				t.Fatalf("message acknowledgement = %q, want %q", got, wantAck)
			}
		})
	}
}

func TestCompactKeepsLatestWorkResult(t *testing.T) {
	f := newControllerFixture(t)
	h := newRuns(t, "compact")
	const id = "p/compact-result"
	done := h.start(id)
	h.await(id, func(s status) bool { return s.LastCompleted == "first" })
	if err := h.ctl("compact", id, "--op-id", "shrink"); err != nil {
		t.Fatal(err)
	}
	for _, method := range []string{"fixture/compact-begin", "fixture/compact-end"} {
		if err := h.ctl("rpc", id, method); err != nil {
			t.Fatal(err)
		}
	}
	dir := filepath.Join(h.root, filepath.FromSlash(id))
	observation, err := waitJob(h.ctx, dir, true)
	if err != nil || observation.Result == nil || observation.Result.Number != 1 || observation.Result.TurnID != "first" {
		t.Fatalf("wait picked a compaction result: %+v, %v", observation, err)
	}
	got := cliOutput(t, 0, nil, f.cx, "result", "local:"+id, "--wait", "--full")
	if !bytes.Contains(got, []byte("STATUS: DONE first")) {
		t.Fatalf("default result did not preserve the first work report: %q", got)
	}
	if err := h.ctl("close", id); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestAutomaticCompactionLeavesOrdinaryTurnSteerable(t *testing.T) {
	h := newRuns(t, "manual")
	done := h.start("job")
	h.await("job", func(s status) bool { return s.Turn == "first" })
	if err := h.ctl("rpc", "job", "fixture/auto-compact"); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CXRUN_MSG_NAME", compactTestMessage)
	if err := h.ctl("say", "job", "hello"); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := h.ctl("rpc", "job", "fixture/noop"); err != nil {
			t.Fatal(err)
		}
	}
	in, err := scanInbox(filepath.Join(h.root, "job"))
	if err != nil {
		t.Fatal(err)
	}
	if got := in.acks[in.first[compactTestMessage]].Result; got != "delivered" {
		t.Fatalf("steer acknowledgement = %q", got)
	}
	if err := h.ctl("close", "job"); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestCompactSteerRejection(t *testing.T) {
	const legacy = "cannot steer a compact turn"
	for _, tc := range []struct {
		err  rpcError
		want bool
	}{
		{rpcError{Code: -32600, Message: legacy}, true},
		{rpcError{Code: -32600, Data: json.RawMessage(`{"codexErrorInfo":{"activeTurnNotSteerable":{"turnKind":"compact"}}}`)}, true},
		{rpcError{Code: -32000, Message: legacy}, false},
		{rpcError{Code: -32600, Message: "cannot steer a review turn"}, false},
		{rpcError{Code: -32600, Message: "no active turn to steer"}, false},
	} {
		if got := compactSteerRejection(&tc.err); got != tc.want {
			t.Errorf("%+v classified as compact rejection = %t, want %t", tc.err, got, tc.want)
		}
	}
}
