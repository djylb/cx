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
	data := cliOutput(t, 0, nil, f.cx, "wait", "--timeout", "10s", "--job", "local:p/cmd", "--job", "local:p/agent")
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
