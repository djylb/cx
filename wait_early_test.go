package main

import (
	"os"
	"testing"
)

func TestWaitOneHoldsBeforeFirstTurnSeals(t *testing.T) {
	f := newControllerFixture(t)
	waitFixture(t, os.Getenv("CXRUN_STATE"), "p/early", status{Project: "p", Job: "early", RunID: "early", Engine: "codex", Session: "fixture", State: "waiting", Turn: "t1"})
	cliStreams(t, 124, nil, f.cx, "wait", "local:p/early", "--timeout", "2s")
}
