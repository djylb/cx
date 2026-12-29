package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/djylb/timeshim"
)

func TestBriefRateLimitExpires(t *testing.T) {
	clock := timeshim.NewFake(time.Unix(100, 0))
	reset := clock.Now().Unix() + 10
	s := status{State: "waiting", Thread: "fixture", CompletedRateLimited: true}
	s.update(rateLimitSnapshot{Primary: &rateLimitReading{UsedPercent: 100, ResetsAt: &reset}})
	check := func(phase string, limited bool, deadline *int64) {
		t.Helper()
		raw, err := json.Marshal(briefStatus(t.Context(), "", s, clock.Now().Unix()))
		if err != nil {
			t.Fatal(err)
		}
		var got struct {
			Status string
			Phase  string
			Rate   struct {
				Reset   *int64 `json:"reset_at"`
				Limited bool   `json:"rate_limited"`
			} `json:"rate_limit"`
		}
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatal(err)
		}
		if got.Status != s.State || got.Phase != phase || got.Rate.Limited != limited ||
			(deadline == nil && got.Rate.Reset != nil) ||
			(deadline != nil && (got.Rate.Reset == nil || *got.Rate.Reset != *deadline)) {
			t.Fatalf("unexpected brief: %s", raw)
		}
	}
	check("rate_limited", true, &reset)
	s.CompletedRateLimited = false
	check("rate_limited", true, &reset)
	clock.Advance(10 * time.Second)
	check("idle", false, nil)
	s.CompletedRateLimited = true
	check("rate_limited", true, nil)
}

func TestSayReportsMissingThread(t *testing.T) {
	f := newControllerFixture(t)
	dir, err := jobDir(os.Getenv("CXRUN_STATE"), "p/ended")
	if err != nil {
		t.Fatal(err)
	}
	if err := writeFixtureStatus(dir, status{Project: "p", Job: "ended", RunID: "fixture", State: "done", Engine: "codex"}); err != nil {
		t.Fatal(err)
	}
	_, diagnostic := cliStreams(t, 1, nil, f.cx, "say", "local:p/ended", "continue")
	if !strings.Contains(diagnostic, "no saved thread") {
		t.Fatalf("unexpected diagnostic: %s", diagnostic)
	}
}

func TestControllerListBrief(t *testing.T) {
	f := newControllerFixture(t)
	dir, err := jobDir(os.Getenv("CXRUN_STATE"), "p/ended")
	if err != nil {
		t.Fatal(err)
	}
	s := status{Project: "p", Job: "ended", Session: "fixture", RunID: "fixture", State: "done", Engine: "codex", Thread: "saved"}
	if err := writeFixtureStatus(dir, s); err != nil {
		t.Fatal(err)
	}
	out := cliOutput(t, 0, nil, f.cx, "ls", "--brief", "--json")
	var row struct{ Status, Phase string }
	if err := json.Unmarshal(out, &row); err != nil || row.Status != "done" || row.Phase != "ended" {
		t.Fatalf("unexpected listing: %s (%v)", out, err)
	}
	out = cliOutput(t, 0, nil, f.cx, "ls", "--finished", "--brief")
	if !strings.Contains(string(out), "PHASE") || !strings.Contains(string(out), "ended") {
		t.Fatalf("unexpected table: %s", out)
	}
}

func TestControllerSayResumesEndedThread(t *testing.T) {
	f := newControllerFixture(t)
	root := os.Getenv("CXRUN_STATE")
	work := t.TempDir()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(exe, filepath.Join(f.home, "codex")); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("FIXMODE", "sealed-patches")
	t.Setenv("CXRUN_PREAMBLE_FILE", "")
	prompt := filepath.Join(f.home, "prompt")
	if err := os.WriteFile(prompt, []byte("task"), 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := fixtureContext(t)
	defer cancel()
	h := &testRuns{t: t, ctx: ctx, root: root, work: work, prompt: prompt, runs: map[string]chan error{}}
	const id = "p/resumable"
	done := make(chan error, 1)
	go func() { done <- run(ctx, h.args(id)) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(fixtureLimit):
			t.Error("fixture runner did not stop")
		}
	})
	initial := h.await(id, func(s status) bool { return s.State == "waiting" && s.Finished == 1 })
	cliOutput(t, 0, nil, f.cx, "close", "local:"+id)
	h.await(id, func(s status) bool { return s.State == "done" })
	out := cliOutput(t, 0, nil, f.cx, "say", "local:"+id, "second round")
	t.Cleanup(func() {
		cliOutput(t, 0, nil, f.cx, "close", "local:"+id)
	})
	if !msgName.MatchString(strings.TrimSpace(string(out))) {
		t.Fatalf("unexpected say receipt: %s", out)
	}
	final := h.await(id, func(s status) bool { return s.Finished == 2 })
	if final.RunID != initial.RunID || final.Thread != initial.Thread ||
		final.Restarts != initial.Restarts+1 || final.LastCompleted != "second" {
		t.Fatalf("unexpected resumed state: %+v", final)
	}
}

// A running turn clears the mark that the previous, limited turn left, unless a window is
// still exhausted. An observation of the limited turn keeps it.
func TestRateLimitClearsWhenNextTurnRuns(t *testing.T) {
	s := status{CompletedRateLimited: true, TurnStatus: "failed"}
	if !s.rateLimit(1).RateLimited {
		t.Fatal("a turn that failed on a limit is not reported")
	}
	s.TurnStatus = "inProgress"
	if s.rateLimit(1).RateLimited {
		t.Fatal("the running turn still shows the previous limit")
	}
	view, err := json.Marshal(waitObservation{status: s}.view(1))
	if err != nil || !strings.Contains(string(view), `"rate_limited":true`) {
		t.Fatalf("observation lost the limit: %s (%v)", view, err)
	}
	reset := int64(100)
	s.Primary = &rateLimitWindow{ResetAt: &reset, UsedPercent: 100}
	if !s.rateLimit(1).RateLimited {
		t.Fatal("an exhausted window is not reported during a turn")
	}
}

// Codex announces an empty meter right before a usage-limit error. It must not erase the
// reset time of the exhausted window.
func TestEmptyMeterKeepsResetTime(t *testing.T) {
	reset := int64(200)
	var s status
	s.update(rateLimitSnapshot{LimitID: "codex", Primary: &rateLimitReading{ResetsAt: &reset, UsedPercent: 100}})
	s.update(rateLimitSnapshot{LimitID: "premium"})
	if rate := s.rateLimit(100); !rate.RateLimited || rate.ResetAt == nil || *rate.ResetAt != reset || s.LimitID != "codex" {
		t.Fatalf("lost the exhausted window: %+v", s.rateLimitStatus)
	}
	s.update(rateLimitSnapshot{LimitID: "premium", Primary: &rateLimitReading{UsedPercent: 5}})
	if s.LimitID != "premium" || s.Primary.UsedPercent != 5 || s.Primary.ResetAt != nil {
		t.Fatalf("a real reading of another meter was not taken: %+v", s.rateLimitStatus)
	}
}
