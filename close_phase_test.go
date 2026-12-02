package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/djylb/timeshim"
)

func TestClosePendingPhaseUsesRunnerClaim(t *testing.T) {
	for _, test := range []struct {
		name string
		want string
	}{
		{"published", "runner claim is unconfirmed. Job state is running"},
		{"claimed", "was claimed by the runner and terminal state is pending"},
		{"withdrawn", "close request withdrawn because its target turn changed"},
	} {
		t.Run(test.name, func(t *testing.T) {
			root := t.TempDir()
			t.Setenv("CXRUN_STATE", root)
			t.Setenv("CXRUN_TURN_ID", "turn")
			initFixtureState(t, root)
			dir := filepath.Join(root, "job")
			s := status{Job: "job", RunID: "fixture", Engine: "codex", State: "running", Turn: "turn", TurnStatus: "inProgress"}
			c := config{RunID: s.RunID, Engine: s.Engine}
			if err := register(root, dir, c, s); err != nil {
				t.Fatal(err)
			}
			owner, err := lockPath(filepath.Join(dir, "owner.lock"), 0)
			if err != nil || owner == nil {
				t.Fatal(owner, err)
			}
			defer closeBestEffort(owner)
			ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
			defer stop()
			clock := timeshim.NewFake(time.Now())
			done := make(chan error, 1)
			go func() {
				done <- nodeCLI(clockContext(ctx, clock), []string{"control-action", "close", "job", "--cmd-id", "fixture-close"})
			}()
			if err = clock.WaitDeadline(ctx, clock.Now().Add(50*time.Millisecond)); err != nil {
				t.Fatal(err)
			}
			if test.name != "published" {
				r := runner{dir: dir, c: c, s: s, ctx: ctx}
				startFixtureWriter(t, &r)
				if test.name == "withdrawn" {
					r.s.Turn = "next-turn"
				}
				if _, taken, takeErr := r.takeMarker("close"); takeErr != nil || taken != (test.name == "claimed") {
					t.Fatalf("take close = %t, %v", taken, takeErr)
				}
				defer closeBestEffort(r.inbox.tail)
			}
			clock.Advance(time.Minute)
			select {
			case err = <-done:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("close error = %v, want %q", err, test.want)
			}
			if test.name != "withdrawn" && (!errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), `"fixture-close"`)) {
				t.Fatalf("close error lacks deadline or original id: %v", err)
			}
		})
	}
}

func TestControllerCloseReportsSavedTerminalAndRetriesCleanup(t *testing.T) {
	f := newControllerFixture(t)
	dir := filepath.Join(f.home, "state", "p", "close-fixture")
	s := status{Job: "close-fixture", Project: "p", Engine: "codex", State: "done", Generation: 3}
	if err := writeFixtureStatus(dir, s); err != nil {
		t.Fatal(err)
	}
	tmp := filepath.Join(dir, jobTempDir)
	if err := os.Mkdir(tmp, 0700); err != nil {
		t.Fatal(err)
	}
	owner, err := lockPath(filepath.Join(dir, "owner.lock"), 0)
	if err != nil || owner == nil {
		t.Fatal(owner, err)
	}
	defer closeBestEffort(owner)
	job := "local:p/close-fixture"
	_, diag := cliStreams(t, 1, nil, f.cx, "close", job)
	for _, want := range []string{`terminal state "done" (generation 3)`, "Close cleanup incomplete", "owner.lock", "cx status JOB"} {
		if !strings.Contains(diag, want) {
			t.Fatalf("close diagnostic missing %q: %s", want, diag)
		}
	}
	if _, err = os.Stat(tmp); err != nil {
		t.Fatalf("close should preserve temp files while owner holds lock: %v", err)
	}
	if err = owner.Close(); err != nil {
		t.Fatal(err)
	}
	cliOutput(t, 0, nil, f.cx, "close", job)
	cliOutput(t, 0, nil, f.cx, "close", job)
	if _, err = os.Stat(tmp); !os.IsNotExist(err) {
		t.Fatalf("retry should remove temp files: %v", err)
	}
	if current, _, err := loadJobStatus(dir); err != nil || !current.final || current.State != s.State || current.Generation != s.Generation {
		t.Fatalf("retry changed terminal job: %+v, %v", current, err)
	}
}
