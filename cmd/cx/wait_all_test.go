package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestWaitAllTerminalBatch(t *testing.T) {
	f := newControllerFixture(t)
	root := os.Getenv("CXRUN_STATE")
	passed := waitFixture(t, root, "p/passed", status{Project: "p", Job: "passed", RunID: "pass", Engine: "cmd", Session: "fixture", State: "done", ExitCode: new(int64(0))})
	if err := passed.saveTerminal(); err != nil {
		t.Fatal(err)
	}
	pending := waitFixture(t, root, "p/pending", status{Project: "p", Job: "pending", RunID: "pending", Engine: "cmd", Session: "fixture", State: "running"})
	filters := []string{"--cursor", "batch", "--job", "local:p/passed", "--job", "local:p/pending"}
	if out := cliOutput(t, 124, nil, f.cx, append([]string{"wait", "--all", "--timeout", "1s"}, filters...)...); len(out) != 0 {
		t.Fatalf("partial batch: %s", out)
	}
	pending.s.State, pending.s.ExitCode = "failed", new(int64(37))
	if err := pending.saveTerminal(); err != nil {
		t.Fatal(err)
	}
	data := cliOutput(t, 1, nil, f.cx, append([]string{"wait", "--all", "--timeout", "10s"}, filters...)...)
	var rows []waitReport
	if err := json.Unmarshal(data, &rows); err != nil || len(rows) != 2 {
		t.Fatalf("invalid batch: %s (%v)", data, err)
	}
	if rows[0].Host != "local" || rows[0].Job != "passed" || rows[0].Code != 0 || rows[0].Event != "terminal" ||
		rows[1].Job != "pending" || rows[1].Code != 1 || rows[1].ExitCode == nil || *rows[1].ExitCode != 37 {
		t.Fatalf("unexpected batch: %s", data)
	}
	if out := cliOutput(t, 124, nil, f.cx, append([]string{"wait", "--any", "--timeout", "1s"}, filters...)...); len(out) != 0 {
		t.Fatalf("terminal result replayed by --any: %s", out)
	}
	if out := cliOutput(t, 0, nil, f.cx, "wait", "--all", "--project", "empty", "--timeout", "10s"); strings.TrimSpace(string(out)) != "[]" {
		t.Fatalf("empty batch: %s", out)
	}
	// --job without --any or --all implies --all, with or without a cursor.
	if out := cliOutput(t, 1, nil, f.cx, append([]string{"wait", "--timeout", "10s"}, filters...)...); !strings.Contains(string(out), `"job":"pending"`) {
		t.Fatalf("implied --all with a cursor: %s", out)
	}
	cliOutput(t, 2, nil, f.cx, "wait", "--any", "--all")
}

func TestWaitJobSuggestsRegisteredProject(t *testing.T) {
	f := newControllerFixture(t)
	for _, project := range []string{"owner", "other"} {
		waitFixture(t, os.Getenv("CXRUN_STATE"), project+"/same", status{Project: project, Job: "same", RunID: project, State: "running"})
	}
	for _, mode := range []string{"--any", "--all"} {
		out, diag := cliStreams(t, 11, nil, f.cx, "wait", mode, "--job", "local:directory/same", "--timeout", "10s")
		if len(out) != 0 || !strings.Contains(diag, "local:directory/same not registered") ||
			!strings.Contains(diag, "local:other/same") || !strings.Contains(diag, "local:owner/same") {
			t.Fatalf("%s: %q (%s)", mode, out, diag)
		}
	}
}

func TestWaitAllSettlesIdleAgentTurns(t *testing.T) {
	f := newControllerFixture(t)
	root := os.Getenv("CXRUN_STATE")
	done := waitFixture(t, root, "p/cmd", status{Project: "p", Job: "cmd", RunID: "cmd", Engine: "cmd", Session: "fixture", State: "done", ExitCode: new(int64(0))})
	if err := done.saveTerminal(); err != nil {
		t.Fatal(err)
	}
	waitFixture(t, root, "p/agent", status{Project: "p", Job: "agent", RunID: "agent", Engine: "opencode", Session: "fixture",
		State: "waiting", Finished: 1, Turn: "t1", LastCompleted: "t1", TurnStatus: "completed", CompletedStatus: "completed"})
	// --job alone implies --all.
	data, diag := cliStreams(t, 0, nil, f.cx, "wait", "--timeout", "10s", "--job", "local:p/cmd", "--job", "local:p/agent")
	if !strings.Contains(diag, "waiting until all 2 jobs settle") {
		t.Fatalf("diagnostic: %s", diag)
	}
	var rows []waitReport
	if err := json.Unmarshal(data, &rows); err != nil || len(rows) != 2 {
		t.Fatalf("invalid batch: %s (%v)", data, err)
	}
	for _, row := range rows {
		want := map[string]string{"cmd": "terminal", "agent": "idle"}[row.Job]
		if row.Host != "local" || row.Event != want || row.Code != 0 {
			t.Fatalf("unexpected row: %s", data)
		}
	}
}

func TestWaitAllPendingSayKeepsAgentActive(t *testing.T) {
	f := newControllerFixture(t)
	root := os.Getenv("CXRUN_STATE")
	r := waitFixture(t, root, "p/agent", status{Project: "p", Job: "agent", RunID: "agent", Engine: "opencode", Session: "fixture",
		State: "waiting", Finished: 1, Turn: "t1", LastCompleted: "t1", TurnStatus: "completed", CompletedStatus: "completed"})
	msg, err := newRecord("msg", inboxMessage{Text: "next"})
	if err != nil {
		t.Fatal(err)
	}
	msg.ID = "say-1"
	if _, err = appendJobMailbox(t.Context(), r.dir, "inbox", nil, msg, nil); err != nil {
		t.Fatal(err)
	}
	// The sealed first turn must not settle a job whose next turn is queued.
	cliOutput(t, 124, nil, f.cx, "wait", "--timeout", "2s", "--job", "local:p/agent")
}

func TestWaitReportsFailedSubmission(t *testing.T) {
	f := newControllerFixture(t)
	dir, err := submissionDir("local", "p/broken")
	if err != nil {
		t.Fatal(err)
	}
	if err = os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err = writeJSON(filepath.Join(dir, "submission.json"), submissionProgress{State: "submit_failed", Project: "p", Job: "broken",
		Host: "local", Reason: "packet receive: fixture"}); err != nil {
		t.Fatal(err)
	}
	_, diag := cliStreams(t, 1, nil, f.cx, "wait", "--timeout", "20s", "--job", "local:p/broken")
	if !strings.Contains(diag, "submission failed: packet receive: fixture") {
		t.Fatalf("diagnostic: %s", diag)
	}
}

func TestWaitAnyReportsFailedSubmissionOnce(t *testing.T) {
	f := newControllerFixture(t)
	save := func(job, session, state, reason string) {
		t.Helper()
		dir, err := submissionDir("local", "p/"+job)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
		if err = writeJSON(filepath.Join(dir, "submission.json"), submissionProgress{State: state, Project: "p", Job: job,
			Host: "local", Session: session, Reason: reason}); err != nil {
			t.Fatal(err)
		}
	}
	wait := func(want int, timeout string) waitReport {
		t.Helper()
		out := cliOutput(t, want, nil, f.cx, "wait", "--any", "--session", "fixture", "--timeout", timeout)
		var row waitReport
		if want != 124 {
			if err := json.Unmarshal(out, &row); err != nil {
				t.Fatalf("%v: %s", err, out)
			}
		}
		return row
	}
	save("old", "fixture", "submit_failed", "before the cursor")
	wait(124, "7s")
	save("other", "elsewhere", "submit_failed", "another session")
	save("broken", "fixture", "submit_failed", "psmux: fixture")
	first := wait(8, "20s")
	if first.Job != "broken" || first.Host != "local" || first.Event != "submission" || first.State != "submit_failed" ||
		first.Reason != "psmux: fixture" || first.StatusCommand != "cx status local:p/broken" {
		t.Fatalf("event: %+v", first)
	}
	wait(124, "7s")
	save("broken", "fixture", "submit_unverified", "second attempt")
	if second := wait(8, "20s"); second.Job != "broken" || second.State != "submit_unverified" || second.EventID == first.EventID {
		t.Fatalf("second attempt: %+v", second)
	}
}

func TestWaitAllRunsBesideAnotherWaiter(t *testing.T) {
	f := newControllerFixture(t)
	root := os.Getenv("CXRUN_STATE")
	for _, job := range []string{"one", "two"} {
		r := waitFixture(t, root, "p/"+job, status{Project: "p", Job: job, RunID: job, Engine: "cmd", Session: "fixture", State: "done", ExitCode: new(int64(0))})
		if err := r.saveTerminal(); err != nil {
			t.Fatal(err)
		}
	}
	cursor, err := cursorFile("wait", "shared", "sessions", snapSum([]byte("fixture")), "cursor")
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(filepath.Dir(cursor), "local.json")
	if err = atomicWrite(file, []byte("{}")); err != nil {
		t.Fatal(err)
	}
	wait := func(want int, args ...string) string {
		t.Helper()
		return string(cliOutput(t, want, nil, f.cx, append([]string{"wait", "--session", "fixture", "--cursor", "shared", "--timeout", "10s"}, args...)...))
	}
	release, err := registerWaitObserver(t.Context(), cursor+".lock", "shared", "use --cursor NAME")
	if err != nil {
		t.Fatal(err)
	}
	out := wait(0, "--all", "--job", "local:p/one")
	release()
	if !strings.Contains(out, `"job":"one"`) {
		t.Fatalf("batch beside an observer: %s", out)
	}
	// The observer still owes this event, so its cursor must not have moved.
	if data, readErr := os.ReadFile(file); readErr != nil || string(data) != "{}" {
		t.Fatalf("cursor moved under an observer: %s (%v)", data, readErr)
	}
	// Without an observer the batch counts as reported.
	wait(0, "--all", "--job", "local:p/one")
	if out = wait(0, "--any"); !strings.Contains(out, `"job":"two"`) {
		t.Fatalf("event after a batch: %s", out)
	}
}

func TestMergeWaitCursorKeepsNewerPositions(t *testing.T) {
	file := filepath.Join(t.TempDir(), "cursor.json")
	if err := atomicWrite(file, []byte(`{"p/a":{"dir_key":"a","event_id":"newer"},"p/b":{"dir_key":"b"}}`)); err != nil {
		t.Fatal(err)
	}
	before := []byte(`{"p/a":{"dir_key":"a"},"p/b":{"dir_key":"b"}}`)
	next := []byte(`{"p/a":{"dir_key":"a","event_id":"batch"},"p/b":{"dir_key":"b","event_id":"batch"}}`)
	if err := mergeWaitCursor(t.Context(), file, before, next); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeWaitBaseline(data)
	if err != nil || got["p/a"].EventID != "newer" || got["p/b"].EventID != "batch" {
		t.Fatalf("merged cursor: %s (%v)", data, err)
	}
}

func TestWaitHoldsForSubmissionInProgress(t *testing.T) {
	f := newControllerFixture(t)
	root := os.Getenv("CXRUN_STATE")
	// The same tag in another project must not be offered while p/same registers.
	other := waitFixture(t, root, "other/same", status{Project: "other", Job: "same", RunID: "other", Engine: "cmd", Session: "fixture", State: "done", ExitCode: new(int64(0))})
	if err := other.saveTerminal(); err != nil {
		t.Fatal(err)
	}
	dir, err := submissionDir("local", "p/same")
	if err != nil {
		t.Fatal(err)
	}
	if err = os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err = writeJSON(filepath.Join(dir, "submission.json"), submissionProgress{State: "submitting", Project: "p", Job: "same", Host: "local"}); err != nil {
		t.Fatal(err)
	}
	worker, err := lockPath(filepath.Join(dir, "worker.lock"), os.O_CREATE)
	if err != nil || worker == nil {
		t.Fatalf("worker lock: %v", err)
	}
	defer closeBestEffort(worker)
	for _, mode := range []string{"--any", "--all"} {
		if _, diag := cliStreams(t, 124, nil, f.cx, "wait", mode, "--job", "local:p/same", "--timeout", "1s"); strings.Contains(diag, "other/same") {
			t.Fatalf("%s: %s", mode, diag)
		}
	}
	// Registered jobs are still watched meanwhile.
	out := cliOutput(t, 0, nil, f.cx, "wait", "--any", "--from-start", "--cursor", "mixed", "--job", "local:p/same", "--job", "local:other/same", "--timeout", "10s")
	if !strings.Contains(string(out), `"project":"other"`) {
		t.Fatalf("registered job: %s", out)
	}
}
