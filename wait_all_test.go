package main

import (
	"encoding/json"
	"os"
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
	_, diag := cliStreams(t, 2, nil, f.cx, append([]string{"wait"}, filters...)...)
	if !strings.Contains(diag, "cx wait --any --cursor X --job") {
		t.Fatalf("missing usage example: %s", diag)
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
