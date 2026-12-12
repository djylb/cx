package main

import (
	"os"
	"testing"
)

func TestWaitJobAcceptsRecordedRoute(t *testing.T) {
	f := newControllerFixture(t)
	done := waitFixture(t, os.Getenv("CXRUN_STATE"), "p/bare", status{Project: "p", Job: "bare", RunID: "bare", Engine: "cmd", Session: "fixture", State: "done", ExitCode: new(int64(0))})
	if err := done.saveTerminal(); err != nil {
		t.Fatal(err)
	}
	if err := rememberRoute("p/bare", "local"); err != nil {
		t.Fatal(err)
	}
	cliOutput(t, 0, nil, f.cx, "wait", "--job", "p/bare", "--timeout", "10s")
}
