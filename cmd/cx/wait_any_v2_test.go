package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/djylb/timeshim"
)

func TestWaitAnyDeadlineDuringOutboxReplay(t *testing.T) {
	root := t.TempDir()
	t.Setenv("CXRUN_STATE", root)
	r := waitFixture(t, root, "p/job", status{Project: "p", Job: "job", RunID: "run",
		Engine: "codex", State: "waiting", Finished: 1, LastCompleted: "one", CompletedStatus: "completed"})
	snapWriteTest(t, filepath.Join(r.dir, "result", "turn-1", acceptanceFilename), `{"status":"passed"}`)
	cursor := filepath.Join(t.TempDir(), "cursor.json")
	snapWriteTest(t, cursor, "{}")
	func() {
		lock, err := lockMailbox(t.Context(), mailboxLockPath(r.dir, "outbox"))
		if err != nil {
			t.Fatal(err)
		}
		defer closeBestEffort(lock)
		if out := fixtureCLI(t, 124, "wait", "--any", "--project", "p", "--since-file", cursor, "--timeout", "250ms"); out != "" {
			t.Fatalf("deadline during outbox replay: %q", out)
		}
	}()
	var saved map[string]waitCursor
	if err := readJSON(cursor, &saved); err != nil || len(saved) != 0 {
		t.Fatalf("deadline advanced cursor: %v, %v", saved, err)
	}
	out := fixtureCLI(t, 0, "wait", "--any", "--project", "p", "--since-file", cursor, "--timeout", "10s")
	var report waitReport
	if err := json.Unmarshal([]byte(out), &report); err != nil || report.Job != "job" || report.Event == "" {
		t.Fatalf("retry did not deliver a job event: %s (%v)", out, err)
	}
}

func TestWaitAnySinceFileStartsNow(t *testing.T) {
	ctx, cancel := fixtureContext(t)
	defer cancel()
	root := t.TempDir()
	r := waitFixture(t, root, "p/job", status{Project: "p", Job: "job", Session: "manager",
		RunID: "run", Engine: "codex", State: "waiting", Finished: 1, Turn: "one", LastCompleted: "one", CompletedStatus: "completed"})
	identity, _, _, identityErr := captureJobIdentity(r.dir)
	if identityErr != nil {
		t.Fatal(identityErr)
	}
	mail := agentMail{Type: "send", To: "parent", Text: "before the cursor"}
	if err := appendMail(ctx, r.dir, identity, "old-mail", &mail); err != nil {
		t.Fatal(err)
	}
	if err := r.begin("two"); err != nil {
		t.Fatal(err)
	}
	queued := waitFixture(t, root, "p/queued", status{Project: "p", Job: "queued", Session: "manager",
		RunID: "queue", Engine: "cmd", State: "queued"})
	if err := queued.setQueueReason("fixture blocked"); err != nil {
		t.Fatal(err)
	}
	terminal := waitFixture(t, root, "p/terminal", status{Project: "p", Job: "terminal", Session: "manager",
		RunID: "terminal", Engine: "cmd", State: "done"})
	if err := terminal.saveTerminal(); err != nil {
		t.Fatal(err)
	}
	question := waitFixture(t, root, "p/question", status{Project: "p", Job: "question", Session: "manager",
		RunID: "question", Engine: "codex", State: "waiting_input", InputKind: "next_turn", Finished: 1, LastCompleted: "one"})
	file := filepath.Join(t.TempDir(), "wait.json")
	start := time.Now()
	clock := timeshim.NewFake(start)
	bounded, stop := timeshim.WithTimeout(clockContext(ctx, clock), clock, 2*time.Second)
	defer stop()
	done := make(chan error, 1)
	var out bytes.Buffer
	go func() { done <- waitAny(bounded, root, []string{"p"}, "manager", file, false, &out) }()
	if err := clock.WaitDeadline(ctx, start.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	clock.Advance(2 * time.Second)
	select {
	case err := <-done:
		if !errors.Is(err, errObserveTimeout) || out.Len() != 0 {
			t.Fatalf("new cursor reported historical events: %s (%v)", &out, err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var saved map[string]waitCursor
	if err := readJSON(file, &saved); err != nil || saved["p/job"].Finished != 1 || saved["p/job"].OutboxSeq != mail.Seq ||
		saved["p/queued"].QueueGeneration != queued.s.QueueGeneration || saved["p/terminal"].Terminal != waitTerminalKey(terminal.s) ||
		saved["p/question"].Question != questionKey(question.s) {
		t.Fatalf("initial cursor: %+v (%v)", saved, err)
	}

	log, logErr := openJobFile(filepath.Join(r.dir, "progress.log"), jobFileAppend)
	if logErr != nil {
		t.Fatal(logErr)
	}
	defer closeBestEffort(log)
	r.log = log
	if err := r.finish(turn{ID: "two", Status: "failed", Error: &turnError{RateLimited: true}}); err != nil {
		t.Fatal(err)
	}
	if err := r.begin("three"); err != nil {
		t.Fatal(err)
	}
	if err := r.finish(turn{ID: "three", Status: "failed", Error: &turnError{Message: "unrelated failure"}}); err != nil {
		t.Fatal(err)
	}
	for _, expected := range []struct {
		number int64
		rate   bool
	}{{2, true}, {3, false}} {
		out.Reset()
		if err := waitAny(ctx, root, []string{"p"}, "manager", file, true, &out); err != nil {
			t.Fatal(err)
		}
		var got waitReport
		if err := json.Unmarshal(out.Bytes(), &got); err != nil || got.Turn != expected.number || got.RateLimited != expected.rate ||
			got.Outcome != "failed" || got.Code != 1 || got.Next != fmt.Sprintf("cx result local:p/job --turn %d", expected.number) {
			t.Fatalf("turn %d event: %s (%v)", expected.number, &out, err)
		}
	}
}

func TestWaitAnyNamedCursorHistoryAndDuplicate(t *testing.T) {
	f := newControllerFixture(t)
	root := os.Getenv("CXRUN_STATE")
	add := func(p, session, tag string, count int) {
		t.Helper()
		r := waitFixture(t, root, p+"/"+tag, status{Project: p, Job: tag, Session: session, RunID: p + "-" + tag,
			Engine: "codex", State: "waiting"})
		for i := 1; i <= count; i++ {
			r.s.Finished = int64(i)
			r.s.LastCompleted, r.s.CompletedStatus = fmt.Sprint(i), "completed"
			if err := r.save(); err != nil {
				t.Fatal(err)
			}
		}
	}
	add("a", "manager", "excluded", 1)
	add("p", "other", "excluded", 1)
	add("p", "manager", "job", 2)
	add("q", "manager", "job", 1)
	t.Setenv("CX_SESSION", "")
	t.Setenv("OPENCODE_SESSION_ID", "manager")
	cursor, err := cursorFile("wait", "history", "sessions", snapSum([]byte("manager")), "cursor")
	if err != nil {
		t.Fatal(err)
	}
	observerPath := cursor + ".lock"
	record := observerPath + ".owner"
	// An unlocked record can remain after an observer crashes, even when its PID is live.
	if err = atomicWrite(record, []byte(fmt.Sprintf("PID %d, started stale", os.Getpid()))); err != nil {
		t.Fatal(err)
	}
	started := time.Date(2026, 11, 28, 1, 2, 3, 0, time.UTC)
	ctx := clockContext(t.Context(), timeshim.NewFake(started))
	func() {
		release, registerErr := registerWaitObserver(ctx, observerPath, "history", "use --cursor NAME")
		if registerErr != nil {
			t.Fatal(registerErr)
		}
		defer release()
		out, diag := cliStreams(t, exitCursorBusy, nil, f.cx, "wait", "--any", "--cursor", "history", "--timeout", "20s", "--from-start")
		if len(out) != 0 || !strings.Contains(diag, "another process is waiting") ||
			!strings.Contains(diag, fmt.Sprintf("PID %d, started %s", os.Getpid(), started.Format(time.RFC3339))) ||
			!strings.Contains(diag, "another agent in this session; use --cursor NAME") {
			t.Fatalf("cursor conflict: stdout %s, stderr %s", out, diag)
		}
		childCtx, cancel := fixtureContext(t)
		defer cancel()
		child := exec.CommandContext(childCtx, f.cx, "--help")
		if childErr := child.Run(); childErr != nil {
			t.Fatal(childErr)
		}
		pid := child.Process.Pid
		if writeErr := atomicWrite(record, fmt.Appendf(nil, "PID %d, started stale", pid)); writeErr != nil {
			t.Fatal(writeErr)
		}
		out, diag = cliStreams(t, exitCursorBusy, nil, f.cx, "wait", "--any", "--cursor", "history", "--timeout", "20s", "--from-start")
		if len(out) != 0 || !strings.Contains(diag, fmt.Sprintf("The recorded PID %d has exited, but another process still holds the lock", pid)) ||
			!strings.Contains(diag, "lsof -- "+shellQuote(observerPath)) || strings.Contains(diag, "Stop it") {
			t.Fatalf("cursor conflict with stale PID: stdout %s, stderr %s", out, diag)
		}
		cliOutput(t, 0, nil, f.cx, "wait", "--any", "--cursor", "independent", "--project", "p", "--timeout", "20s", "--from-start")
	}()
	if _, statErr := os.Stat(record); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("observer record after release: %v", statErr)
	}
	for i, want := range []string{"cx result local:p/job --turn 1", "cx result local:p/job --turn 2", "cx result local:q/job --turn 1"} {
		args := []string{"wait", "--any", "--project", "p", "--project", "q", "--cursor", "history", "--timeout", "20s"}
		if i == 0 {
			args = append(args, "--from-start")
		}
		out, diag := cliStreams(t, 0, nil, f.cx, args...)
		var got waitReport
		if err = json.Unmarshal(out, &got); err != nil || got.Next != want || got.RateLimited || got.Host != "local" {
			t.Fatalf("expected %s, got %s (%v), stderr %s", want, out, err, diag)
		}
	}
	// A separate named cursor writes the baseline via the real node wire.
	req := waitPollRequest{Projects: []string{"p", "q"}, Session: "manager", Limit: waitPollInterval}
	now := filepath.Join(filepath.Dir(cursor), "now.json")
	poll := jobWaitPoll(endpoint{State: root}, "local", now, req)
	if event, pollErr := poll(t.Context()); pollErr != nil || event.row != nil {
		t.Fatalf("new named cursor returned an event: %+v (%v)", event, pollErr)
	}
	var baseline map[string]waitCursor
	if err = readJSON(now, &baseline); err != nil || len(baseline) != 3 || baseline["a/excluded"].Finished != 1 ||
		baseline["p/job"].Finished != 2 || baseline["q/job"].Finished != 1 {
		t.Fatalf("named baseline: %+v (%v)", baseline, err)
	}
}

func TestWaitAnyUnknownSession(t *testing.T) {
	f := newControllerFixture(t)
	t.Setenv("CX_SESSION", "")
	out, diag := cliStreams(t, 2, nil, f.cx, "wait", "--any", "--timeout", "20s")
	if len(out) != 0 || !strings.Contains(diag, "set CX_SESSION or use --session or --all-sessions") {
		t.Fatalf("unknown session diagnostic: %s (%s)", out, diag)
	}
}

func TestWaitAnyHostRetryAndDeadline(t *testing.T) {
	for _, mode := range []string{"peer-ready", "recovery", "all-unreachable", "peer-pending"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := fixtureContext(t)
			defer cancel()
			start := time.Unix(150, 0)
			clock := timeshim.NewFake(start)
			bounded, stop := timeshim.WithTimeout(clockContext(ctx, clock), clock, 10*time.Second)
			defer stop()
			calls := make(chan int, 4)
			peer := make(chan struct{})
			warnings := make(chan string, 5)
			dir := t.TempDir()
			first, second := filepath.Join(dir, "first.json"), filepath.Join(dir, "second.json")
			old := []byte("{}")
			newer := []byte(`{"newer":true}`)
			if err := atomicWrite(first, old); err != nil {
				t.Fatal(err)
			}
			n := 0
			sources := []*waitSource{
				{file: first, label: "first", jobHost: true, lastResponse: start.Add(-time.Minute).UTC(), poll: func(context.Context) (waitDelivery, error) {
					n++
					calls <- n
					if mode == "recovery" && n == 3 {
						return waitDelivery{row: "recovered", before: old, cursor: newer}, nil
					}
					return waitDelivery{}, waitUnavailable{context.DeadlineExceeded}
				}},
				{file: second, label: "second", jobHost: true, poll: func(ctx context.Context) (waitDelivery, error) {
					if mode == "all-unreachable" {
						return waitDelivery{}, waitUnavailable{ctlExit(9)}
					}
					select {
					case <-peer:
						return waitDelivery{row: "healthy", cursor: old}, nil
					case <-ctx.Done():
						return waitDelivery{}, ctx.Err()
					}
				}},
			}
			var out bytes.Buffer
			done := make(chan error, 1)
			go func() {
				done <- waitForAny(bounded, sources, &out, func(format string, args ...any) {
					warnings <- fmt.Sprintf(format, args...)
				})
			}()
			nextCall := func(want int) {
				t.Helper()
				select {
				case got := <-calls:
					if got != want {
						t.Fatalf("attempt %d, want %d", got, want)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			var diag string
			nextCall(1)
			if err := clock.WaitDeadline(ctx, start.Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "peer-ready":
				close(peer)
			case "recovery":
				clock.Advance(time.Second)
				nextCall(2)
				if err := clock.WaitDeadline(ctx, start.Add(3*time.Second)); err != nil {
					t.Fatal(err)
				}
				clock.Advance(2 * time.Second)
				nextCall(3)
			case "all-unreachable":
				// A pending host and a confirmed outage have different summaries.
				// Let both hosts report failure before expiring this observation.
				for range 2 {
					select {
					case line := <-warnings:
						diag += line
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
				}
				clock.Advance(10 * time.Second)
			case "peer-pending":
				clock.Advance(10 * time.Second)
			}
			select {
			case err := <-done:
				switch mode {
				case "peer-ready":
					if err != nil || out.String() != "\"healthy\"\n" {
						t.Fatalf("healthy peer: %s (%v)", &out, err)
					}
				case "recovery":
					saved, readErr := readWaitCursorFile(first)
					if err != nil || out.String() != "\"recovered\"\n" || readErr != nil || !bytes.Equal(saved, newer) {
						t.Fatalf("recovered cursor: %s (%v), saved %s (%v)", &out, err, saved, readErr)
					}
				case "all-unreachable", "peer-pending":
					want := ctlExit(124)
					if mode == "all-unreachable" {
						want = 9
					}
					if !errors.Is(err, want) || out.Len() != 0 {
						t.Fatalf("offline deadline: %s (%v)", &out, err)
					}
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			close(warnings)
			for warning := range warnings {
				diag += warning
			}
			recoveries := strings.Count(diag, "first recovered after")
			if strings.Count(diag, "first observation failed, retrying (attempt 0s)") != 1 ||
				(mode == "recovery") != strings.Contains(diag, "first recovered after 3s") || recoveries > 1 ||
				strings.Contains(diag, "observation failures on all selected hosts (first last response "+start.Add(-time.Minute).UTC().Format(time.RFC3339)+", second)") != (mode == "all-unreachable") {
				t.Fatalf("unexpected warnings: %q", diag)
			}
		})
	}
}

func TestWaitAnyConcurrentCursorNeverRegresses(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cursor.json")
	old, latest := []byte("{}"), []byte("{\"latest\":true}")
	if err := atomicWrite(path, old); err != nil {
		t.Fatal(err)
	}
	if _, advanced, err := updateWaitCursor(t.Context(), path, old, latest, nil); err != nil || !advanced {
		t.Fatal(err)
	}
	got, advanced, err := updateWaitCursor(t.Context(), path, old, []byte("{\"stale\":true}"), func() error {
		t.Fatal("emitted a stale event")
		return nil
	})
	if err != nil || advanced || !bytes.Equal(got, latest) {
		t.Fatalf("stale delivery moved cursor to %s (%v)", got, err)
	}
}

func TestWaitAnyRestoresSilentNodeCursorBeforeDeadline(t *testing.T) {
	f := newControllerFixture(t)
	ctx, cancel := fixtureContext(t)
	defer cancel()
	t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
	offline := filepath.Join(f.home, "offline")
	requests := filepath.Join(f.home, "requests")
	t.Setenv("CX_WAIT_FIXTURE_OFFLINE", offline)
	t.Setenv("CX_WAIT_FIXTURE_REQUESTS", requests)
	script := `#!/bin/sh
set -eu
while [ "$1" != -- ]; do shift; done
shift 2
if [ -f "$CX_WAIT_FIXTURE_OFFLINE" ]; then
  printf 'cx-wire: ready\n' >&2
  exec sleep 120
fi
IFS= read -r request
printf '%s\n' "$request" >>"$CX_WAIT_FIXTURE_REQUESTS"
command=$*
printf '%s\n' "$request" | /bin/sh -c "${command% watch-wire} wire"
`
	if err := os.WriteFile(filepath.Join(f.home, "ssh"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	remoteRoot := t.TempDir()
	r := waitFixture(t, remoteRoot, "p/job", status{Project: "p", Job: "job", Session: "manager", RunID: "remote",
		Engine: "cmd", State: "running"})
	file := filepath.Join(f.home, "worker.json")
	poll := jobWaitPoll(endpoint{SSH: "fixture", CX: f.cx, State: remoteRoot}, "worker", file,
		waitPollRequest{Session: "manager", Limit: waitPollInterval})
	if event, err := poll(ctx); err != nil || event.row != nil {
		t.Fatalf("initialize remote cursor: %+v (%v)", event, err)
	}
	if err := os.WriteFile(offline, nil, 0600); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	clock := timeshim.NewFake(start)
	// The 30s server poll and 15s client grace leave time inside a
	// 55s observation for another node call with a shorter poll.
	bounded, stop := timeshim.WithTimeout(clockContext(ctx, clock), clock, 55*time.Second)
	defer stop()
	warnings := make(chan string, 3)
	done := make(chan error, 1)
	var out bytes.Buffer
	go func() {
		sources := []*waitSource{{poll: poll, file: file, label: "worker", jobHost: true}}
		done <- waitForAny(bounded, sources, &out, func(format string, args ...any) {
			warnings <- fmt.Sprintf(format, args...)
		})
	}()
	if err := clock.WaitDeadline(ctx, start.Add(32*time.Second)); err != nil {
		t.Fatal(err)
	}
	clock.Advance(45 * time.Second)
	select {
	case warning := <-warnings:
		if !strings.Contains(warning, "worker observation failed, retrying (attempt 45s)") || !strings.Contains(warning, "wait-poll") {
			t.Fatal(warning)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := clock.WaitDeadline(ctx, start.Add(46*time.Second)); err != nil {
		t.Fatal(err)
	}
	r.s.State, r.s.Finished, r.s.Turn, r.s.LastCompleted, r.s.CompletedStatus = "done", 1, "1", "1", "completed"
	if err := r.publishTurnReport(r.s.Turn, []byte("command output")); err != nil {
		t.Fatal(err)
	}
	if err := r.saveTerminal(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(offline); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Second)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var row waitReport
	if err := json.Unmarshal(out.Bytes(), &row); err != nil || row.ReportTurn != 1 || row.Next != "cx result worker:p/job --turn 1 --refresh" {
		t.Fatalf("reconnected event: %s (%v)", &out, err)
	}
	wire, err := os.ReadFile(requests)
	if err != nil {
		t.Fatal(err)
	}
	frames := bytes.Split(bytes.TrimSpace(wire), []byte("\n"))
	if len(frames) != 2 {
		t.Fatalf("expected baseline and reconnect frames: %s", wire)
	}
	var reconnect invocation
	if err = json.Unmarshal(frames[1], &reconnect); err != nil || len(reconnect.Args) != 2 {
		t.Fatalf("invalid reconnect frame: %s (%v)", frames[1], err)
	}
	var req waitPollRequest
	if err = json.Unmarshal([]byte(reconnect.Args[1]), &req); err != nil || req.Limit != 3*time.Second || req.Cursor == nil {
		t.Fatalf("reconnect did not shorten the poll with the saved cursor: %+v (%v)", req, err)
	}
}

func TestWaitAnyFollowsAdoptionWithoutReplayingAcknowledgedEvents(t *testing.T) {
	f := newControllerFixture(t)
	ctx, cancel := fixtureContext(t)
	defer cancel()
	root := os.Getenv("CXRUN_STATE")
	dir := filepath.Join(root, "p", "job")
	if err := os.MkdirAll(filepath.Dir(dir), 0700); err != nil {
		t.Fatal(err)
	}
	s := status{Project: "p", Job: "job", Session: "source", RunID: "adoption", Engine: "cmd", State: "done",
		Finished: 1, Turn: "1", LastCompleted: "1", CompletedStatus: "completed"}
	if err := register(filepath.Dir(dir), dir, config{Project: "p", Engine: s.Engine, Session: s.Session, RunID: s.RunID}, s); err != nil {
		t.Fatal(err)
	}
	if err := writeFixtureStatus(dir, s); err != nil {
		t.Fatal(err)
	}
	cursorPath := func(session string) string {
		t.Helper()
		path, err := cursorFile("wait", "default", "sessions", snapSum([]byte(session)), "local.json")
		if err != nil {
			t.Fatal(err)
		}
		return path
	}
	wait := func(session string, extra ...string) waitReport {
		t.Helper()
		out := cliOutput(t, 0, nil, f.cx, append([]string{"wait", "--any", "--session", session, "--timeout", "20s"}, extra...)...)
		var row waitReport
		if err := json.Unmarshal(out, &row); err != nil || row.Event != "terminal" || row.EventID == "" || row.Turn != 1 {
			t.Fatalf("wait in %s: %s (%v)", session, out, err)
		}
		return row
	}
	before := wait("source", "--from-start")
	destination := cursorPath("destination")
	init := jobWaitPoll(endpoint{State: root}, "local", destination, waitPollRequest{Session: "destination", Limit: waitPollInterval})
	if event, err := init(ctx); err != nil || event.row != nil {
		t.Fatalf("initialize destination: %+v (%v)", event, err)
	}
	cliOutput(t, 0, nil, f.cx, "adopt", "local:p/job", "--session", "destination")
	for _, op := range []string{"ls", "overview"} {
		for _, session := range []string{"source", "destination"} {
			out := cliOutput(t, 0, nil, f.cx, op, "--session", session, "--json")
			if bytes.Contains(out, []byte(`"job":"job"`)) != (session == "destination") {
				t.Fatalf("%s in %s after adoption: %s", op, session, out)
			}
		}
	}
	after := wait("destination")
	if before.EventID != after.EventID {
		t.Fatalf("adoption changed event identity: %s to %s", before.EventID, after.EventID)
	}
	cliOutput(t, 0, nil, f.cx, "adopt", "local:p/job", "--session", "source")
	for _, session := range []string{"source", "destination"} {
		var saved map[string]waitCursor
		if err := readJSON(cursorPath(session), &saved); err != nil {
			t.Fatal(err)
		}
		assertNoWaitAnyEvent(t, ctx, root, "p", session, saved)
	}
}

func TestWaitAnyKeepsDeliveredPositionAcrossRunReplacement(t *testing.T) {
	for _, tc := range []struct {
		name, state, outcome string
		turn                 int64
		seed                 bool
	}{
		{"resumed-rate-limit", "running", "failed", 2, false},
		{"resumed-interrupt", "running", "interrupted", 1, false},
		{"repeated-third-turn", "waiting", "completed", 3, false},
		{"closed-after-completion", "done", "completed", 1, false},
		{"new-session-starts-now", "waiting", "completed", 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := fixtureContext(t)
			defer cancel()
			root := t.TempDir()
			const id = "deploy-dev/ci-green"
			s := status{Project: "deploy-dev", Job: "ci-green", Session: "new-session", Engine: "codex", RunID: "original",
				State: "waiting", Finished: tc.turn, LastCompleted: "old-turn", CompletedStatus: tc.outcome,
				CompletedRateLimited: tc.name == "resumed-rate-limit"}
			r := waitFixture(t, root, id, s)
			projects := []string{s.Project}
			baseline, err := initialWaitBaseline(ctx, root, s.Session, !tc.seed)
			if err != nil {
				t.Fatal(err)
			}
			if !tc.seed {
				row, pollErr := pollWaitAny(ctx, root, waitPollRequest{Projects: projects, Session: s.Session}, baseline)
				if pollErr != nil || row.Event != "completion" || row.Turn != tc.turn {
					t.Fatalf("initial delivery: %+v (%v)", row, pollErr)
				}
			}
			s.State = tc.state
			for _, run := range []string{"replacement", "replacement-again"} {
				s.RunID = run
				if writeErr := writeFixtureStatus(r.dir, s); writeErr != nil {
					t.Fatal(writeErr)
				}
				assertNoWaitAnyEvent(t, ctx, root, s.Project, s.Session, baseline)
			}
			s.Finished++
			s.LastCompleted, s.CompletedStatus, s.State = "new-turn", "completed", "waiting"
			s.CompletedRateLimited = false
			if err = writeFixtureStatus(r.dir, s); err != nil {
				t.Fatal(err)
			}
			row, err := pollWaitAny(ctx, root, waitPollRequest{Projects: projects, Session: s.Session}, baseline)
			if err != nil || row.Event != "completion" || row.Turn != s.Finished {
				t.Fatalf("completion after restart: %+v (%v)", row, err)
			}
		})
	}
}

func TestWaitAnyDeduplicatesWireReplay(t *testing.T) {
	f := newControllerFixture(t)
	ctx, cancel := fixtureContext(t)
	defer cancel()
	cursor := filepath.Join(t.TempDir(), "wait.json")
	replies := t.TempDir()
	t.Setenv("WAIT_REPLIES", replies)
	t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
	script := `#!/bin/sh
set -eu
if [ "$1" = -G ]; then exit 1; fi
for phase in first offline replay next; do
  if [ -f "$WAIT_REPLIES/$phase" ]; then
    mv "$WAIT_REPLIES/$phase" "$WAIT_REPLIES/used-$phase"
    if [ "$phase" = offline ]; then exit 255; fi
    cat "$WAIT_REPLIES/used-$phase"
    exit 0
  fi
done
exit 1
`
	if err := os.WriteFile(filepath.Join(f.home, "ssh"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	for i, phase := range []string{"first", "offline", "replay", "next"} {
		eventID, turn := "first-id", 1
		if phase == "next" {
			eventID, turn = "next-id", 2
		}
		reply := fmt.Sprintf(`{"row":{"project":"p","job":"job","event":"completion","event_id":%q,"turn":%d},"cursor":{"p/job":{"state_cursor":"1:0:%d","completed_turns":%d}}}`, eventID, turn, i+1, turn)
		if err := os.WriteFile(filepath.Join(replies, phase), []byte(reply), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := atomicWrite(cursor, []byte("{}")); err != nil {
		t.Fatal(err)
	}
	source := func() *waitSource {
		poll := jobWaitPoll(endpoint{SSH: "fixture", CX: f.cx}, "worker", cursor, waitPollRequest{Limit: waitPollInterval})
		return &waitSource{poll: poll, file: cursor, label: "worker", jobHost: true}
	}
	var out bytes.Buffer
	if err := waitForAny(ctx, []*waitSource{source()}, &out, func(string, ...any) {}); err != nil || !strings.Contains(out.String(), "first-id") {
		t.Fatalf("first delivery: %s (%v)", &out, err)
	}
	out.Reset()
	start := time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)
	clock := timeshim.NewFake(start)
	done := make(chan error, 1)
	go func() {
		done <- waitForAny(clockContext(ctx, clock), []*waitSource{source()}, &out, func(string, ...any) {})
	}()
	if err := clock.WaitDeadline(ctx, start.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Second)
	select {
	case err := <-done:
		if err != nil || !strings.Contains(out.String(), "next-id") || strings.Contains(out.String(), "first-id") {
			t.Fatalf("delivery after reconnect: %s (%v)", &out, err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestWaitAnyTerminalStaysAcknowledgedInSameDirectory(t *testing.T) {
	ctx, cancel := fixtureContext(t)
	defer cancel()
	root := t.TempDir()
	s := status{Project: "p", Job: "job", RunID: "first", Engine: "cmd", State: "done"}
	const id = "p/job"
	dir, err := jobDir(root, id)
	if err != nil {
		t.Fatal(err)
	}
	var baseline map[string]waitCursor
	if !t.Run("same directory", func(t *testing.T) {
		r := waitFixture(t, root, id, s)
		if err = r.saveTerminal(); err != nil {
			t.Fatal(err)
		}
		baseline, err = initialWaitBaseline(ctx, root, "", true)
		if err != nil {
			t.Fatal(err)
		}
		var row *waitReport
		row, err = pollWaitAny(ctx, root, waitPollRequest{}, baseline)
		if err != nil || row.Event != "terminal" {
			t.Fatalf("initial terminal: %+v (%v)", row, err)
		}
		s.RunID = "second"
		if err = writeFixtureStatus(dir, s); err != nil {
			t.Fatal(err)
		}
		assertNoWaitAnyEvent(t, ctx, root, "p", "", baseline)
	}) {
		return
	}
	// The subtest has released the fixture owner. Keep the old directory
	// alive so its identity cannot be reused when re-registering.
	if err = os.Rename(dir, filepath.Join(root, ".old")); err != nil {
		t.Fatal(err)
	}
	// Even a reused run ID must not hide a newly registered directory.
	next := waitFixture(t, root, id, status{Project: "p", Job: "job", RunID: "first", Engine: "cmd", State: "done"})
	if err = next.saveTerminal(); err != nil {
		t.Fatal(err)
	}
	row, err := pollWaitAny(ctx, root, waitPollRequest{}, baseline)
	if err != nil || row.Event != "terminal" {
		t.Fatalf("new directory terminal: %+v (%v)", row, err)
	}
}

func TestWaitAnyTerminalSeparatesInterruptedTurnFromResult(t *testing.T) {
	f := newControllerFixture(t)
	root := os.Getenv("CXRUN_STATE")
	const id = "p/turn-limit"
	s := status{Project: "p", Job: "turn-limit", Session: "fixture", RunID: "run", Engine: "codex", Thread: "thread",
		State: "waiting", Finished: 1, Turn: "one", LastCompleted: "one", CompletedStatus: "completed", Generation: 1}
	r := waitFixture(t, root, id, s)
	if err := r.publishTurnReport("one", []byte("first report")); err != nil {
		t.Fatal(err)
	}
	if _, err := sealTurn(t.Context(), r.dir, s, 1); err != nil {
		t.Fatal(err)
	}
	wait := func(code int) waitReport {
		t.Helper()
		out := cliOutput(t, code, nil, f.cx, "wait", "--any", "--from-start", "--job", "local:"+id, "--timeout", "5s")
		var row waitReport
		if err := json.Unmarshal(out, &row); err != nil {
			t.Fatalf("decode event: %s (%v)", out, err)
		}
		return row
	}
	if row := wait(0); row.Event != "completion" || row.Turn != 1 {
		t.Fatalf("first completion: %+v", row)
	}
	r.s.State, r.s.Turn, r.s.TurnStatus = "failed", "two", "inProgress"
	if err := r.saveTerminal(); err != nil {
		t.Fatal(err)
	}
	identity, ended, _, err := captureJobIdentity(r.dir)
	if err != nil {
		t.Fatal(err)
	}
	terminal := wait(1)
	if terminal.Event != "terminal" || terminal.State != "failed" || terminal.Generation != 1 || terminal.Finished != 1 ||
		terminal.Turn != 0 || terminal.InterruptedTurn != 2 || terminal.RecoverableTurn != 1 || terminal.Current != nil ||
		terminal.Next != "cx result local:p/turn-limit --turn 1 --refresh" || terminal.StatusCommand != "cx status local:p/turn-limit" {
		t.Fatalf("terminal event before recovery: %+v", terminal)
	}
	if result := cliOutput(t, 0, nil, f.cx, strings.Fields(terminal.Next)[1:]...); !bytes.Contains(result, []byte("first report")) {
		t.Fatalf("advertised result: %s", result)
	}

	// Reproduce the state a resumed runner publishes after recovering turn two
	// and starting queued work while a previously selected terminal event is sent.
	r.s.State, r.s.TurnStatus, r.s.LastCompleted, r.s.CompletedStatus = "waiting", "interrupted", "two", "interrupted"
	r.s.Finished, r.s.Generation, r.s.Restarts = 2, 2, 1
	startFixtureWriter(t, r)
	if err = r.publishTurnReport("two", []byte("recovered report")); err != nil {
		t.Fatal(err)
	}
	if err = r.save(); err != nil {
		t.Fatal(err)
	}
	if _, err = sealTurn(t.Context(), r.dir, r.s, 2); err != nil {
		t.Fatal(err)
	}
	r.s.State, r.s.Turn, r.s.TurnStatus = "running", "three", "inProgress"
	if err = r.save(); err != nil {
		t.Fatal(err)
	}
	terminal.describeTerminal(t.Context(), identity, r.dir, ended)
	terminal.setNext("local")
	if terminal.State != "failed" || terminal.Generation != 1 || terminal.Finished != 1 || terminal.RecoverableTurn != 2 ||
		terminal.Current == nil || terminal.Current.State != "running" || terminal.Current.Generation != 2 || terminal.Current.Finished != 2 ||
		terminal.Next != "cx result local:p/turn-limit --turn 2 --refresh" {
		t.Fatalf("terminal event after recovery: %+v, current %+v", terminal, terminal.Current)
	}
	if result := cliOutput(t, 0, nil, f.cx, strings.Fields(terminal.Next)[1:]...); !bytes.Contains(result, []byte("recovered report")) {
		t.Fatalf("advertised recovered result: %s", result)
	}
	if row := wait(1); row.Event != "completion" || row.Turn != 2 || row.EventID == terminal.EventID {
		t.Fatalf("completion after terminal acknowledgement: %+v", row)
	}
}

func TestWaitAnyFirstTurnTimeoutKeepsWorkspaceForSay(t *testing.T) {
	f := newControllerFixture(t)
	root, work := os.Getenv("CXRUN_STATE"), t.TempDir()
	t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("FIXMODE", "first-turn-timeout")
	policy := t.TempDir()
	t.Setenv("CX_POLICY_DIR", policy)
	snapWriteTest(t, filepath.Join(policy, "preamble.md"), "")
	t.Setenv("CX_SNAPSHOT_STORE", filepath.Join(f.home, "snapshots"))
	if err := os.Symlink(f.cx, filepath.Join(f.home, "codex")); err != nil {
		t.Fatal(err)
	}
	prompt := filepath.Join(f.home, "prompt")
	snapWriteTest(t, prompt, "task")
	cliOutput(t, 0, nil, "git", "-C", work, "init", "-q")
	snapWriteTest(t, filepath.Join(work, "input.txt"), "input")

	const id, addr = "p/first-limit", "local:p/first-limit"
	dir := filepath.Join(root, filepath.FromSlash(id))
	cliOutput(t, 0, nil, f.cx, "run", "local", work, "first-limit", prompt, "--engine", "codex", "--no-tools", "--context", "none", "--turn-timeout", "2s")
	t.Cleanup(func() { cliOutput(t, 0, nil, f.cx, "close", addr) })
	wait := func(code int) waitReport {
		t.Helper()
		out := cliOutput(t, code, nil, f.cx, "wait", "--any", "--from-start", "--job", addr, "--timeout", "15s")
		var row waitReport
		if err := json.Unmarshal(out, &row); err != nil {
			t.Fatalf("decode event: %s (%v)", out, err)
		}
		return row
	}
	terminal := wait(1)
	if terminal.Event != "terminal" || terminal.State != "failed" || terminal.Generation != 1 || terminal.Finished != 0 ||
		terminal.InterruptedTurn != 1 || terminal.RecoverableTurn != 0 || terminal.ReportTurn != 0 || terminal.Next != "" ||
		terminal.Current != nil || terminal.StatusCommand != "cx status "+addr {
		t.Fatalf("first-turn terminal event: %+v", terminal)
	}
	var ended status
	out := cliOutput(t, 0, nil, f.cx, strings.Fields(terminal.StatusCommand)[1:]...)
	if err := json.Unmarshal(out, &ended); err != nil {
		t.Fatal(err)
	}
	if ended.Generation != terminal.Generation || ended.Thread == "" ||
		ended.RunID == "" || ended.Finished != 0 || !strings.Contains(ended.Error, "turn first exceeded") {
		t.Fatalf("terminal status: %s", out)
	}
	brief := cliOutput(t, 0, nil, f.cx, "ls", addr, "--brief", "--json")
	var row struct{ Status, Phase string }
	if err := json.Unmarshal(brief, &row); err != nil {
		t.Fatal(err)
	}
	if row.Status != "failed" || row.Phase != "ended" {
		t.Fatalf("retry eligibility: %s", brief)
	}
	for _, opts := range [][]string{{"--turn", "1", "--refresh"}, {"--wait", "--json"}, {}} {
		result, diag := cliStreams(t, 44, nil, f.cx, append([]string{"result", addr}, opts...)...)
		if len(result) != 0 || !strings.Contains(diag, "turn 1 not sealed (job is failed)") ||
			!strings.Contains(diag, "cx patch "+shellQuote(addr)+" --refresh --full") {
			t.Fatalf("first turn before recovery: stdout=%s stderr=%s", result, diag)
		}
	}
	if patch := cliOutput(t, 0, nil, f.cx, "patch", addr, "--refresh", "--full"); !bytes.Contains(patch, []byte("+first-turn-edit")) {
		t.Fatalf("retained edit before recovery: %s", patch)
	}
	var saved config
	if err := readJobConfig(dir, &saved); err != nil {
		t.Fatal(err)
	}
	if saved.Dir == work {
		t.Fatalf("expected an isolated checkout: %s", saved.Dir)
	}
	checkWorkspace := func() {
		t.Helper()
		b, err := os.ReadFile(filepath.Join(saved.Dir, "first-turn-edit"))
		if err != nil {
			t.Fatal(err)
		}
		if string(b) != "first-turn-edit" {
			t.Fatalf("partial edit: %q", b)
		}
	}
	checkWorkspace()
	if receipt := cliOutput(t, 0, nil, f.cx, "say", addr, "second round"); !msgName.MatchString(strings.TrimSpace(string(receipt))) {
		t.Fatalf("say receipt: %s", receipt)
	}
	if event := wait(1); event.Event != "completion" || event.Turn != 1 || event.Outcome != "interrupted" || event.EventID == terminal.EventID {
		t.Fatalf("recovered first turn: %+v", event)
	}
	if event := wait(0); event.Event != "completion" || event.Turn != 2 || event.Outcome != "completed" {
		t.Fatalf("new turn: %+v", event)
	}
	out = cliOutput(t, 0, nil, f.cx, "status", addr)
	var resumed status
	if err := json.Unmarshal(out, &resumed); err != nil {
		t.Fatal(err)
	}
	if resumed.Generation != 2 || resumed.Restarts != 1 || resumed.RunID != ended.RunID || resumed.Thread != ended.Thread {
		t.Fatalf("resumed status: %s", out)
	}
	var resumedConfig config
	if err := readJobConfig(dir, &resumedConfig); err != nil {
		t.Fatal(err)
	}
	if resumedConfig.Dir != saved.Dir {
		t.Fatalf("resumed checkout: %s, want %s", resumedConfig.Dir, saved.Dir)
	}
	checkWorkspace()
	if result := cliOutput(t, 0, nil, f.cx, "result", addr, "--turn", "1", "--refresh", "--full"); !bytes.Contains(result, []byte("partial first turn")) {
		t.Fatalf("recovered first-turn report: %s", result)
	}
	for _, want := range []struct {
		turn          int64
		outcome, kind string
		reason        *turnEndReason
	}{
		{1, "interrupted", "progress", &turnEndReason{Kind: "turn_timeout", Limit: "2s"}},
		{2, "completed", "final", nil},
	} {
		out := cliOutput(t, 0, nil, f.cx, "result", addr, "--turn", fmt.Sprint(want.turn), "--refresh", "--json")
		var got resultOutput
		if err := json.Unmarshal(out, &got); err != nil || got.Turn != want.turn || got.Outcome == nil || *got.Outcome != want.outcome ||
			got.ReportKind != want.kind || got.ExitCode != nil || (got.EndReason == nil) != (want.reason == nil) ||
			got.EndReason != nil && *got.EndReason != *want.reason {
			t.Fatalf("turn %d metadata: %s (%v)", want.turn, out, err)
		}
	}
	if patch := cliOutput(t, 0, nil, f.cx, "patch", addr, "--turn", "1", "--full"); !bytes.Contains(patch, []byte("+first-turn-edit")) {
		t.Fatalf("first-turn patch: %s", patch)
	}
}

func TestWaitAnyTerminalDistinguishesMissingAndUnsealedReports(t *testing.T) {
	for _, tc := range []struct {
		name, engine, next string
		completed, report  int64
	}{
		{name: "missing command report", engine: "cmd", completed: 1},
		{name: "unsealed snapshot report", engine: "codex", report: 1, next: "cx result local:p/result --turn 1 --refresh"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newControllerFixture(t)
			root := os.Getenv("CXRUN_STATE")
			s := status{Project: "p", Job: "result", Session: "fixture", Engine: tc.engine, RunID: "run",
				State: "waiting", Finished: 1, Turn: "turn-one", LastCompleted: "turn-one", CompletedStatus: "completed"}
			r := waitFixture(t, root, "p/result", s)
			baseline, err := initialWaitBaseline(t.Context(), root, s.Session, false)
			if err != nil {
				t.Fatal(err)
			}
			if tc.report > 0 {
				if err = r.publishTurnReport(s.Turn, []byte("published report")); err != nil {
					t.Fatal(err)
				}
				if err = os.Mkdir(filepath.Join(r.dir, "input"), 0700); err != nil {
					t.Fatal(err)
				}
				if err = os.WriteFile(filepath.Join(r.dir, "input", "manifest.json"), []byte("bad manifest"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			r.s.State = "failed"
			if err = r.saveTerminal(); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := fixtureContext(t)
			defer cancel()
			row, err := pollWaitAny(ctx, root, waitPollRequest{Session: s.Session}, baseline)
			if err != nil {
				t.Fatal(err)
			}
			row.setNext("local")
			if row.Event != "terminal" || row.Turn != tc.completed || row.RecoverableTurn != 0 || row.ReportTurn != tc.report || row.Next != tc.next {
				t.Fatalf("wrong terminal result hints: %+v", row)
			}
			if row.Next != "" {
				cliOutput(t, 44, nil, f.cx, strings.Fields(row.Next)[1:]...)
			}
		})
	}
}

func TestWaitAnyTerminalResultLooksUpReregisteredCommand(t *testing.T) {
	f := newControllerFixture(t)
	root := os.Getenv("CXRUN_STATE")
	const id = "p/replace-result"
	s := status{Project: "p", Job: "replace-result", Session: "fixture", Engine: "cmd", RunID: "old",
		State: "done", Finished: 1, Turn: "1", LastCompleted: "1", CompletedStatus: "completed"}
	old := waitFixture(t, root, id, s)
	publish := func(r *runner, report string) {
		t.Helper()
		if err := r.publishTurnReport(s.Turn, []byte(report)); err != nil {
			t.Fatal(err)
		}
		if err := r.saveTerminal(); err != nil {
			t.Fatal(err)
		}
	}
	publish(old, "old cached report")
	identity, ended, cursor, err := captureJobIdentity(old.dir)
	if err != nil {
		t.Fatal(err)
	}
	cliOutput(t, 0, nil, f.cx, "result", "local:"+id, "--turn", "1")
	if err := os.Rename(old.dir, filepath.Join(root, ".old-result-job")); err != nil {
		t.Fatal(err)
	}
	s.RunID = "replacement"
	replacement := waitFixture(t, root, id, s)
	publish(replacement, "current report")

	oldEvent, _ := waitEvent(ended, waitCursor{}, stateCursor{}, cursor, 0, waitFloor{}, nil, nil)
	oldEvent.describeTerminal(t.Context(), identity, old.dir, ended)
	oldEvent.setNext("local")
	if oldEvent.Turn != 1 || oldEvent.RecoverableTurn != 0 || oldEvent.ReportTurn != 0 || oldEvent.Next != "" {
		t.Fatalf("old terminal advertised a replacement's result: %+v", oldEvent)
	}

	if cached := cliOutput(t, 0, nil, f.cx, "result", "local:"+id, "--turn", "1"); !bytes.Contains(cached, []byte("old cached report")) {
		t.Fatalf("expected to reproduce the stale-cache shortcut: %s", cached)
	}
	var row waitReport
	out := cliOutput(t, 0, nil, f.cx, "wait", "--any", "--from-start", "--job", "local:"+id, "--timeout", "5s")
	if err := json.Unmarshal(out, &row); err != nil || row.Event != "terminal" || row.RecoverableTurn != 0 || row.ReportTurn != 1 ||
		row.Next != "cx result local:p/replace-result --turn 1 --refresh" {
		t.Fatalf("terminal command result: %s (%v)", out, err)
	}
	if result := cliOutput(t, 0, nil, f.cx, strings.Fields(row.Next)[1:]...); !bytes.Contains(result, []byte("current report")) {
		t.Fatalf("refreshed result: %s", result)
	}
}

func TestWaitAnyJobFiltersShareSessionCursor(t *testing.T) {
	f := newControllerFixture(t)
	root := os.Getenv("CXRUN_STATE")
	t.Setenv("CX_SESSION", "manager")
	for _, id := range []string{"p/a-excluded", "p/b-picked", "p/c-picked", "q/a-excluded"} {
		p, job, _ := strings.Cut(id, "/")
		r := waitFixture(t, root, id, status{Project: p, Job: job, Session: "manager", RunID: id, Engine: "cmd", State: "done"})
		if err := r.saveTerminal(); err != nil {
			t.Fatal(err)
		}
	}
	for i, want := range []string{"b-picked", "c-picked", "a-excluded"} {
		args := []string{"wait", "--any", "--project", "p", "--host", "local", "--timeout", "10s"}
		if i < 2 {
			args = append(args, "--job", "local:q/a-excluded", "--job", "local:p/b-picked", "--job=local:p/c-picked")
		}
		if i == 0 {
			args = append(args, "--from-start")
		}
		out := cliOutput(t, 0, nil, f.cx, args...)
		var row waitReport
		if err := json.Unmarshal(out, &row); err != nil || row.Job != want || row.Project != "p" {
			t.Fatalf("expected p/%s, got %s (%v)", want, out, err)
		}
	}
	for _, args := range [][]string{
		{"wait", "--any", "--job", "p/b-picked"},
		{"wait", "--any", "--job", "local:b-picked"},
		{"wait", "local:p/b-picked", "--job", "local:p/b-picked"},
	} {
		cliOutput(t, 2, nil, f.cx, args...)
	}
}

func TestWaitAnyInitializesOnlySelectedHosts(t *testing.T) {
	f := newControllerFixture(t)
	root, remote := os.Getenv("CXRUN_STATE"), t.TempDir()
	t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("CX_HOSTS", "local,worker,win")
	calls := filepath.Join(f.home, "ssh-calls")
	t.Setenv("CX_WAIT_SSH_CALLS", calls)
	config := fmt.Sprintf("[hosts.worker]\nssh='fixture'\ncx=%q\nstate=%q\n[hosts.win]\nssh='slow'\n", f.cx, remote)
	if err := os.MkdirAll(filepath.Join(f.home, ".config", "cx"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(f.home, ".config", "cx", "hosts.toml"), []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	script := `#!/bin/sh
set -eu
printf '%s\n' "$*" >> "$CX_WAIT_SSH_CALLS"
if [ "$1" = -G ]; then exit 1; fi
while [ "$1" != -- ]; do shift; done
shift
if [ "$1" = slow ]; then exec sleep 20; fi
shift
exec /bin/sh -c "$*"
`
	if err := os.WriteFile(filepath.Join(f.home, "ssh"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	add := func(state, job string) {
		t.Helper()
		r := waitFixture(t, state, "p/"+job, status{Project: "p", Job: job, Session: "manager",
			RunID: job, Engine: "cmd", State: "done"})
		if err := r.saveTerminal(); err != nil {
			t.Fatal(err)
		}
	}
	run := func(code int, cursor string, options ...string) []byte {
		t.Helper()
		timeout := "10s"
		if code == 124 {
			timeout = "2s"
		}
		args := []string{"wait", "--any", "--session", "manager", "--cursor", cursor, "--timeout", timeout}
		out, diag := cliStreams(t, code, nil, f.cx, append(args, options...)...)
		diag = withoutRetryNotices(diag)
		if code == 124 {
			// On a loaded host the deadline can also cut a poll short.
			if !strings.Contains(diag, "timed out with no new event") && !strings.Contains(diag, "timed out after observation failures") {
				t.Fatalf("%v: missing timeout notice: %s", options, diag)
			}
			diag = ""
		}
		if diag != "" || (code == 124 && len(out) != 0) {
			t.Fatalf("%v: stdout=%s stderr=%s", options, out, diag)
		}
		return out
	}
	expectEvent := func(out []byte, host, job string) {
		t.Helper()
		var row waitReport
		if err := json.Unmarshal(out, &row); err != nil || row.Host != host || row.Job != job || row.Event != "terminal" {
			t.Fatalf("expected %s:p/%s terminal: %s (%v)", host, job, out, err)
		}
	}
	cursorPath := func(cursor, host string) string {
		t.Helper()
		path, err := cursorFile("wait", cursor, "sessions", snapSum([]byte("manager")), "cursor")
		if err != nil {
			t.Fatal(err)
		}
		return filepath.Join(filepath.Dir(path), host+".json")
	}
	readCursor := func(cursor, host string) []byte {
		t.Helper()
		saved, err := os.ReadFile(cursorPath(cursor, host))
		if err != nil {
			t.Fatal(err)
		}
		return saved
	}

	add(root, "local-old")
	add(remote, "remote-old")
	expectEvent(run(0, "history", "--host", "local", "--from-start"), "local", "local-old")
	run(124, "history", "--host", "local")
	expectEvent(run(0, "now", "--job", "local:p/local-old"), "local", "local-old") // A named job is reported even if it ended earlier.
	if b, err := os.ReadFile(calls); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected SSH calls: %q (%v)", b, err)
	}
	for _, cursor := range []string{"history", "now"} {
		for _, host := range []string{"worker", "win"} {
			if _, err := os.Stat(cursorPath(cursor, host)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("unexpected %s cursor for %s: %v", host, cursor, err)
			}
		}
	}

	// First selection sets the new host's baseline and preserves the existing host's positions.
	localPosition := readCursor("history", "local")
	expectEvent(run(0, "history", "--host", "local", "--host", "worker", "--from-start"), "worker", "remote-old")
	if !bytes.Equal(readCursor("history", "local"), localPosition) {
		t.Fatal("widening scope changed the existing local cursor")
	}
	localPosition = readCursor("now", "local")
	run(124, "now", "--host", "local", "--host", "worker")
	var baseline map[string]waitCursor
	if err := readJSON(cursorPath("now", "worker"), &baseline); err != nil || baseline["p/remote-old"].Terminal == "" {
		t.Fatalf("new worker baseline: %+v (%v)", baseline, err)
	}
	if !bytes.Equal(readCursor("now", "local"), localPosition) {
		t.Fatal("widening scope changed the existing local baseline")
	}
	add(remote, "remote-new")
	expectEvent(run(0, "now", "--host", "worker"), "worker", "remote-new")

	workerPosition := readCursor("now", "worker")
	sshCalls, err := os.ReadFile(calls)
	if err != nil {
		t.Fatal(err)
	}
	add(root, "local-new")
	expectEvent(run(0, "now", "--host", "local"), "local", "local-new")
	if after, err := os.ReadFile(calls); err != nil || !bytes.Equal(after, sshCalls) {
		t.Fatalf("resuming the local cursor made SSH calls: %q (%v)", after, err)
	}
	if !bytes.Equal(readCursor("now", "worker"), workerPosition) {
		t.Fatal("resuming the local cursor changed the worker position")
	}

	// A selected peer with a pending baseline cannot block local delivery.
	expectEvent(run(0, "slow-peer", "--job", "local:p/local-old", "--job", "win:p/job", "--from-start"), "local", "local-old")

	// A baseline timeout followed by a transport failure should report only
	// the transport outage, then recover on the first successful baseline.
	t.Setenv("CX_FIXTURE_FIRST_CALL", filepath.Join(f.home, "first-call"))
	t.Setenv("CX_FIXTURE_DISCONNECT", filepath.Join(f.home, "disconnect"))
	script = strings.Replace(script, "exec /bin/sh", `if mkdir "$CX_FIXTURE_FIRST_CALL" 2>/dev/null; then exit 124; fi
if mkdir "$CX_FIXTURE_DISCONNECT" 2>/dev/null; then exit 255; fi
exec /bin/sh`, 1)
	if err := os.WriteFile(filepath.Join(f.home, "ssh"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	out, diagnostic := cliStreams(t, 0, nil, f.cx, "wait", "--any", "--session", "manager", "--job", "worker:p/remote-old", "--cursor", "new", "--from-start", "--timeout", "20s")
	if strings.Count(diagnostic, "worker observation failed, retrying (attempt ") != 1 || strings.Count(diagnostic, "worker recovered after ") != 1 ||
		!strings.Contains(diagnostic, "connecting to node") {
		t.Fatalf("first poll recovery: stdout=%s stderr=%s", out, diagnostic)
	}
	expectEvent(out, "worker", "remote-old")
}

func TestWaitAnyNewSessionSeedsJobReplacedDuringBaseline(t *testing.T) {
	ctx, cancel := fixtureContext(t)
	defer cancel()
	root := t.TempDir()
	s := status{Project: "deploy-dev", Job: "ci-green", Session: "new-session", RunID: "first",
		Engine: "codex", State: "waiting", Finished: 1, LastCompleted: "old", CompletedStatus: "completed"}
	dir := filepath.Join(root, s.Project, s.Job)
	if err := os.MkdirAll(filepath.Dir(dir), 0700); err != nil {
		t.Fatal(err)
	}
	if err := register(filepath.Dir(dir), dir, config{RunID: s.RunID, Engine: s.Engine}, s); err != nil {
		t.Fatal(err)
	}
	guard, err := registryLock(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	defer closeBestEffort(guard)
	start := time.Unix(150, 0)
	clock := timeshim.NewFake(start)
	type initialResult struct {
		baseline map[string]waitCursor
		err      error
	}
	done := make(chan initialResult, 1)
	go func() {
		baseline, err := initialWaitBaseline(clockContext(ctx, clock), root, s.Session, false)
		done <- initialResult{baseline, err}
	}()
	// An unlocked owner makes the first status projection wait on our registry lock.
	if err := clock.WaitDeadline(ctx, start.Add(20*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	s.RunID, s.State = "second", "done"
	if err := writeFixtureStatus(dir, s); err != nil {
		t.Fatal(err)
	}
	if err := guard.Close(); err != nil {
		t.Fatal(err)
	}
	clock.Advance(20 * time.Millisecond)
	select {
	case got := <-done:
		pos := got.baseline["deploy-dev/ci-green"]
		if got.err != nil || pos.Finished != 1 || pos.RunID != "second" {
			t.Fatalf("fresh session baseline: %+v (%v)", got.baseline, got.err)
		}
		assertNoWaitAnyEvent(t, ctx, root, s.Project, s.Session, got.baseline)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestWaitAnyRateLimitedResetAt(t *testing.T) {
	for _, tc := range []struct {
		name string
		want string
		used int
	}{
		{name: "blocking-window", used: 100, want: "110"},
		{name: "unrelated-window", used: 50, want: "null"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := fixtureContext(t)
			defer cancel()
			root := t.TempDir()
			r := waitFixture(t, root, "p/job", status{Project: "p", Job: "job", RunID: "run",
				Engine: "codex", State: "running", Turn: "one"})
			baseline, err := initialWaitBaseline(ctx, root, "", false)
			if err != nil {
				t.Fatal(err)
			}
			log, err := openJobFile(filepath.Join(r.dir, "progress.log"), jobFileAppend)
			if err != nil {
				t.Fatal(err)
			}
			defer closeBestEffort(log)
			r.log = log
			clock := timeshim.NewFake(time.Unix(100, 0))
			r.clock = clock
			r.s.Primary = &rateLimitWindow{UsedPercent: tc.used, ResetAt: new(int64(110))}
			r.s.Secondary = &rateLimitWindow{UsedPercent: 99, ResetAt: new(int64(105))}
			if err = r.finish(turn{ID: "one", Error: &turnError{RateLimited: true}}); err != nil {
				t.Fatal(err)
			}
			clock.Advance(20 * time.Second)
			r.s.Primary = &rateLimitWindow{UsedPercent: 100, ResetAt: new(int64(130))}
			if err = r.begin("two"); err != nil {
				t.Fatal(err)
			}
			report, err := pollWaitAny(clockContext(ctx, clock), root, waitPollRequest{}, baseline)
			if err != nil {
				t.Fatal(err)
			}
			row, err := json.Marshal(report)
			if err != nil {
				t.Fatal(err)
			}
			var fields map[string]json.RawMessage
			if err := json.Unmarshal(row, &fields); err != nil || report.Turn != 1 || !report.RateLimited ||
				string(fields["reset_at"]) != tc.want {
				t.Fatalf("reset_at: %s (%v)", row, err)
			}
		})
	}
}

// Completions sealed while no observer runs must still be delivered when the
// job is already busy with a later turn at the next observation.
func TestWaitAnyDeliversCompletionsMissedWhileBusy(t *testing.T) {
	ctx, cancel := fixtureContext(t)
	defer cancel()
	root := t.TempDir()
	const id = "demo/long-run"
	s := status{Project: "demo", Job: "long-run", Session: "manager", Engine: "codex", RunID: "run",
		State: "waiting", Finished: 4, LastCompleted: "turn-4", CompletedStatus: "completed"}
	r := waitFixture(t, root, id, s)
	projects := []string{s.Project}
	baseline, err := initialWaitBaseline(ctx, root, s.Session, true)
	if err != nil {
		t.Fatal(err)
	}
	if row, err := pollWaitAny(ctx, root, waitPollRequest{Projects: projects, Session: s.Session}, baseline); err != nil || row.Turn != 4 {
		t.Fatalf("turn 4: %+v (%v)", row, err)
	}
	for turn := int64(5); turn <= 7; turn++ {
		s.Finished, s.LastCompleted, s.CompletedStatus = turn, fmt.Sprintf("turn-%d", turn), "completed"
		s.State, s.TurnStatus = "waiting", ""
		if err := writeFixtureStatus(r.dir, s); err != nil {
			t.Fatal(err)
		}
		s.State, s.TurnStatus, s.Turn = "running", "inProgress", fmt.Sprintf("turn-%d", turn+1)
		if err := writeFixtureStatus(r.dir, s); err != nil {
			t.Fatal(err)
		}
	}
	for turn := int64(5); turn <= 7; turn++ {
		row, err := pollWaitAny(ctx, root, waitPollRequest{Projects: projects, Session: s.Session}, baseline)
		if err != nil || row.Event != "completion" || row.Turn != turn {
			t.Fatalf("turn %d: %+v (%v)", turn, row, err)
		}
	}
	assertNoWaitAnyEvent(t, ctx, root, s.Project, s.Session, baseline)
}

// withoutRetryNotices drops the retry and recovery notices a slow local poll may print on a loaded machine;
// they report timing, not the behavior under test.
func withoutRetryNotices(diag string) string {
	var kept []string
	for line := range strings.Lines(diag) {
		if strings.Contains(line, "observation failed, retrying") || strings.Contains(line, " recovered after ") {
			continue
		}
		kept = append(kept, line)
	}
	return strings.Join(kept, "")
}
