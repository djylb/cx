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

func TestReclaimCommandCheckouts(t *testing.T) {
	f := newControllerFixture(t)
	root := os.Getenv("CXRUN_STATE")
	source := filepath.Join(f.home, "source")
	snapWriteTest(t, filepath.Join(source, "file"), "base\n")
	checkout := make(map[string]string)
	for _, job := range []string{"ended", "borrowed", "busy"} {
		cliOutput(t, 0, nil, f.cx, "run", "local", source, job, "--cmd", "--", "sh", "-c", "echo changed > file")
		cliOutput(t, 0, nil, f.cx, "wait", "local:p/"+job, "--timeout", "30s")
		var c config
		if err := readJobConfig(filepath.Join(root, "p", job), &c); err != nil {
			t.Fatal(err)
		}
		checkout[job] = c.Dir
	}
	borrower := filepath.Join(root, "p", "borrower")
	c := config{Dir: checkout["borrowed"], RunID: "shared", Engine: "codex"}
	if err := register(filepath.Dir(borrower), borrower, c, status{Project: "p", Job: "borrower", Engine: c.Engine, State: "running"}); err != nil {
		t.Fatal(err)
	}
	owner := holdFixtureOwner(t, borrower)
	defer closeBestEffort(owner)
	busy, err := jobOperationLock(t.Context(), root, "p/busy")
	if err != nil {
		t.Fatal(err)
	}
	// Maintenance of the fixture's own jobs runs on the real clock, so this
	// bypasses the schedule that it shares with them.
	reclaim := func(after time.Duration) {
		t.Helper()
		now := time.Now().Add(after)
		ctx := context.WithValue(t.Context(), clockKey{}, timeshim.NewFake(now))
		if finished, reclaimErr := releaseEndedCommands(ctx, root, now); reclaimErr != nil || !finished {
			t.Fatal(finished, reclaimErr)
		}
	}
	expect := func(job string, kept bool) {
		t.Helper()
		if _, statErr := os.Stat(checkout[job]); kept && statErr != nil || !kept && !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("checkout of %s: %v, want kept %v", job, statErr, kept)
		}
	}

	reclaim(commandCheckoutAge - time.Hour)
	expect("ended", true)
	reclaim(commandCheckoutAge + time.Hour)
	expect("ended", false)
	expect("borrowed", true)
	expect("busy", true)
	if patch := string(cliOutput(t, 0, nil, f.cx, "patch", "local:p/ended", "--full")); !strings.Contains(patch, "+changed") {
		t.Fatalf("patch lost with the checkout: %q", patch)
	}
	expectCloseView(t, cliOutput(t, 0, nil, f.cx, "close", "local:p/ended", "--json"), "complete", "done", true)

	if err = busy.Close(); err != nil {
		t.Fatal(err)
	}
	reclaim(commandCheckoutAge + time.Hour)
	expect("busy", false)
	expect("borrowed", true)
}

func TestReclaimCommandCheckoutsInterval(t *testing.T) {
	root := t.TempDir()
	start := time.Now()
	path, err := cacheLockPath(root, ".checkouts")
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct{ after, stamped time.Duration }{
		{0, 0},
		{checkoutReclaimInterval / 2, 0},
		{checkoutReclaimInterval, checkoutReclaimInterval},
	} {
		ctx := context.WithValue(t.Context(), clockKey{}, timeshim.NewFake(start.Add(step.after)))
		if err = reclaimCommandCheckouts(ctx, root); err != nil {
			t.Fatal(err)
		}
		var stamp checkoutReclaimStamp
		if err = readJSON(path+".json", &stamp); err != nil || !stamp.Finished.Equal(start.Add(step.stamped)) {
			t.Fatalf("after %s: last pass at %s, %v", step.after, stamp.Finished.Sub(start), err)
		}
	}
}
