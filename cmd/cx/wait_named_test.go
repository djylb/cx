package main

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
)

func TestWaitAnyReportsNamedSettledJobs(t *testing.T) {
	f := newControllerFixture(t)
	root := os.Getenv("CXRUN_STATE")
	t.Setenv("CX_SESSION", "manager")
	agent := func(tag, state, input string) *runner {
		return waitFixture(t, root, "p/"+tag, status{Project: "p", Job: tag, Session: "manager", RunID: tag, Engine: "opencode",
			State: state, InputKind: input, Finished: 2, Turn: "t2", LastCompleted: "t2", TurnStatus: "completed", CompletedStatus: "completed"})
	}
	agent("idle", "waiting", "")
	agent("question", "waiting_input", "next_turn")
	command := waitFixture(t, root, "p/cmd", status{Project: "p", Job: "cmd", Session: "manager", RunID: "cmd", Engine: "cmd", State: "done", ExitCode: new(int64(0))})
	if err := command.saveTerminal(); err != nil {
		t.Fatal(err)
	}
	queued := agent("say", "waiting", "")
	msg, err := newRecord("msg", inboxMessage{Text: "next"})
	if err != nil {
		t.Fatal(err)
	}
	msg.ID = "say-1"
	if _, err = appendJobMailbox(t.Context(), queued.dir, "inbox", nil, msg, nil); err != nil {
		t.Fatal(err)
	}
	wait := func(code int, timeout string, jobs ...string) waitReport {
		t.Helper()
		args := []string{"wait", "--any", "--timeout", timeout}
		for _, job := range jobs {
			args = append(args, "--job", "local:p/"+job)
		}
		out, diag := cliStreams(t, code, nil, f.cx, args...)
		var row waitReport
		if code == 124 {
			if len(out) != 0 || !strings.Contains(diag, "already reported") {
				t.Fatalf("%v: stdout=%s stderr=%s", jobs, out, diag)
			}
		} else if err := json.Unmarshal(out, &row); err != nil {
			t.Fatalf("%v: stdout=%s stderr=%s (%v)", jobs, out, diag, err)
		}
		return row
	}
	// Watching the whole session starts at the current state and saves the cursor.
	wait(124, "2s")
	for _, want := range []waitReport{
		{Job: "idle", Event: "completion", Turn: 2},
		{Job: "cmd", Event: "terminal"},
	} {
		if row := wait(0, "10s", want.Job); row.Job != want.Job || row.Event != want.Event || row.Turn != want.Turn {
			t.Fatalf("named settled job: %+v, want %+v", row, want)
		}
	}
	if row := wait(6, "10s", "question"); row.Event != "question" || row.Turn != 2 {
		t.Fatalf("named question: %+v", row)
	}
	// Each result is reported once, and a job with a queued message is not settled.
	wait(124, "2s", "idle", "cmd", "say")
}
