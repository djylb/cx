package main

import "testing"

func TestIdleAgentWaitReport(t *testing.T) {
	idle := status{Project: "p", Job: "j", Engine: "opencode", State: "waiting", Finished: 1, Turn: "t1", LastCompleted: "t1", CompletedStatus: "completed", RunID: "r"}
	if r := idleAgentWaitReport(idle); r == nil || r.Event != "idle" || r.Turn != 1 || r.Code != 0 {
		t.Fatalf("sealed idle agent turn not settled: %+v", r)
	}
	for name, s := range map[string]status{
		"command":     {Engine: "cmd", State: "waiting", Finished: 1, Turn: "t1", LastCompleted: "t1"},
		"running":     {Engine: "opencode", State: "running", Finished: 1, Turn: "t2", LastCompleted: "t1"},
		"no turn yet": {Engine: "opencode", State: "waiting"},
		"unsealed":    {Engine: "codex", State: "waiting", Finished: 1, Turn: "t2", LastCompleted: "t1", TurnStatus: "inProgress"},
	} {
		if r := idleAgentWaitReport(s); r != nil {
			t.Errorf("%s: settled unexpectedly: %+v", name, r)
		}
	}
	if !keyEvent.MatchString("opencode/tool") || !keyEvent.MatchString("agy/tool") || !keyEvent.MatchString("claude/tool") {
		t.Fatal("engine tool events missing from the default tail")
	}
}
