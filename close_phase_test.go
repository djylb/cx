package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func expectCloseView(t *testing.T, data []byte, cleanup, state string, terminal bool) closeView {
	t.Helper()
	var v closeView
	if err := json.Unmarshal(data, &v); err != nil || v.Cleanup != cleanup || v.Status != state || v.Terminal != terminal || v.ID == "" {
		t.Fatalf("close receipt = %s (%v), want cleanup=%s status=%s terminal=%t", data, err, cleanup, state, terminal)
	}
	return v
}

func holdFixtureOwner(t *testing.T, dir string) *os.File {
	t.Helper()
	owner, err := lockPath(filepath.Join(dir, "owner.lock"), 0)
	if err != nil || owner == nil {
		t.Fatalf("hold fixture owner: %v", err)
	}
	t.Cleanup(func() { closeBestEffort(owner) })
	return owner
}

func TestControllerCloseCompletesAfterObservationTimeout(t *testing.T) {
	f := newControllerFixture(t)
	root := os.Getenv("CXRUN_STATE")
	input := filepath.Join(f.home, "close-source")
	snapWriteTest(t, filepath.Join(input, "original"), "base\n")
	cliOutput(t, 0, nil, "git", "-C", input, "init", "--quiet")
	cliOutput(t, 0, nil, "git", "-C", input, "add", "original")
	cliOutput(t, 0, nil, "git", "-C", input, "-c", "user.name=fixture", "-c", "user.email=fixture@invalid", "commit", "-qm", "baseline")
	ready, finish := filepath.Join(f.home, "command-ready"), filepath.Join(f.home, "command-finish")
	cliOutput(t, 0, nil, f.cx, "run", "local", input, "late-close", "--cmd", "--", "sh", "-c",
		"echo changed > original; : > \"$1\"; while ! test -f \"$2\"; do sleep .02; done; echo report",
		"close-fixture", ready, finish)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	if err := awaitFixtureFile(ctx, ready); err != nil {
		t.Fatal(err)
	}
	snapWriteTest(t, finish, "")
	job := "local:p/late-close"
	cliOutput(t, 0, nil, f.cx, "wait", job, "--timeout", "30s")
	// Stand in for a runner that has published its result but not finished teardown.
	ownerDir, err := jobDir(root, "p/late-close")
	if err != nil {
		t.Fatal(err)
	}
	scan, err := openJobFile(filepath.Join(ownerDir, "owner.lock"), jobFileLockExisting)
	if err != nil {
		t.Fatal(err)
	}
	defer closeBestEffort(scan)
	if err = awaitFixtureCondition(ctx, func() (bool, error) { return tryAcquireJobOwner(ctx, ownerDir, scan) }); err != nil {
		t.Fatal(err)
	}
	patch := cliOutput(t, 0, nil, f.cx, "patch", job, "--repo", "close-source", "--full")
	if !bytes.Contains(patch, []byte("+changed\n")) {
		t.Fatalf("sealed patch missing payload change: %s", patch)
	}
	dir, err := jobDir(root, "p/late-close")
	if err != nil {
		t.Fatal(err)
	}
	cachedir, err := workDir(dir, status{Project: "p", Job: "late-close"})
	if err != nil || cachedir == dir {
		t.Fatalf("job has no private checkout: %s %v", cachedir, err)
	}
	checkout := filepath.Join(cachedir, "work")
	tmp := filepath.Join(dir, jobTempDir)
	data, diag := cliStreams(t, 124, nil, f.cx, "close", job, "--json", "--timeout", "100ms")
	receipt := expectCloseView(t, data, "pending", "done", true)
	if !strings.Contains(diag, receipt.ID) || !strings.Contains(diag, "node continues the close") {
		t.Fatalf("close diagnostic = %s", diag)
	}
	retry := expectCloseView(t, cliOutput(t, 124, nil, f.cx, "close", job, "--json", "--timeout", "100ms"), "pending", "done", true)
	if retry.ID != receipt.ID {
		t.Fatalf("anonymous close generated a new operation %q, want %q", retry.ID, receipt.ID)
	}
	// The finished runner removed its own scratch directory; the checkout
	// stays until the owner lease is released.
	if _, err = os.Stat(checkout); err != nil {
		t.Fatalf("close modified %s before owner release: %v", checkout, err)
	}
	if err = scan.Close(); err != nil {
		t.Fatal(err)
	}
	// No second close may be needed to drive cleanup after the lease releases.
	if err = awaitRemovedFixtureFile(ctx, checkout); err != nil {
		t.Fatal(err)
	}
	if err = awaitRemovedFixtureFile(ctx, tmp); err != nil {
		t.Fatal(err)
	}
	o, err := newCloseOperation(root, dir, receipt.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := awaitFixtureFile(ctx, o.receiptPath(false)); err != nil {
		t.Fatal(err)
	}
	completed := expectCloseView(t, cliOutput(t, 0, nil, f.cx, "close", job, "--json", "--cmd-id", receipt.ID), "complete", "done", true)
	if completed.ID != receipt.ID || completed.Checkout != "released" {
		t.Fatalf("unexpected cleanup result: %+v", completed)
	}
	if got := cliOutput(t, 0, nil, f.cx, "close", job); len(got) != 0 {
		t.Fatalf("anonymous close success should stay silent: %s", got)
	}
	if got := cliOutput(t, 0, nil, f.cx, "patch", job, "--repo", "close-source", "--full"); !bytes.Equal(got, patch) {
		t.Fatalf("cleanup changed previously collected patch:\n%s\n%s", patch, got)
	}
	cliOutput(t, 0, nil, f.cx, "apply", job)
	if got, err := os.ReadFile(filepath.Join(input, "original")); err != nil || string(got) != "changed\n" {
		t.Fatalf("sealed patch no longer applies: %q (%v)", got, err)
	}
}

func TestNodeCloseContinuesAfterObserverProcessEnds(t *testing.T) {
	f := newControllerFixture(t)
	root := os.Getenv("CXRUN_STATE")
	dir := filepath.Join(root, "p", "disconnected")
	s := status{Job: "disconnected", Project: "p", RunID: "original", Engine: "codex", State: "done", Generation: 3}
	if err := register(filepath.Dir(dir), dir, config{RunID: s.RunID, Engine: s.Engine}, s); err != nil {
		t.Fatal(err)
	}
	tmp := filepath.Join(dir, jobTempDir)
	snapWriteTest(t, filepath.Join(tmp, "reclaim"), "fixture")
	owner := holdFixtureOwner(t, dir)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	observe, disconnect := context.WithCancel(ctx)
	defer disconnect()
	cmd := exec.CommandContext(observe, f.cx, "node", "close", "--job", "p/disconnected", "--cmd-id", "disconnect")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	o, err := newCloseOperation(root, dir, "disconnect")
	if err != nil {
		t.Fatal(err)
	}
	waitErr := awaitFixtureFile(ctx, filepath.Join(o.slot, "terminal.json"))
	disconnect()
	cmdErr := cmd.Wait()
	if waitErr != nil || cmdErr == nil {
		t.Fatalf("observer failed to disconnect during accepted close: %v, %v", waitErr, cmdErr)
	}
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	if err := awaitFixtureFile(ctx, o.receiptPath(false)); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(tmp); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("detached worker did not reclaim job temp: %v", err)
	}
	job := "local:p/disconnected"
	cliOutput(t, 0, nil, f.cx, "clean", job)
	s.RunID, s.Generation = "replacement", 1
	if err := register(filepath.Dir(dir), dir, config{RunID: s.RunID, Engine: s.Engine}, s); err != nil {
		t.Fatal(err)
	}
	snapWriteTest(t, filepath.Join(tmp, "keep"), "new job")
	v := expectCloseView(t, cliOutput(t, 0, nil, f.cx, "close", job, "--json", "--cmd-id", "disconnect"), "complete", "done", true)
	if v.RunID != "original" || v.Generation != 3 {
		t.Fatalf("old operation did not retain its result: %+v", v)
	}
	if _, err := os.Stat(filepath.Join(tmp, "keep")); err != nil {
		t.Fatalf("retry touched replacement state: %v", err)
	}
}

func TestCloseRejectsAdvancedGeneration(t *testing.T) {
	f := newControllerFixture(t)
	root := os.Getenv("CXRUN_STATE")
	dir := filepath.Join(root, "p", "resumed")
	s := status{Job: "resumed", Project: "p", RunID: "same-run", Engine: "codex", State: "done", Generation: 3}
	if err := register(filepath.Dir(dir), dir, config{RunID: s.RunID, Engine: s.Engine}, s); err != nil {
		t.Fatal(err)
	}
	tmp := filepath.Join(dir, jobTempDir)
	snapWriteTest(t, filepath.Join(tmp, "keep"), "fixture")
	owner := holdFixtureOwner(t, dir)
	job := "local:p/resumed"
	expectCloseView(t, cliOutput(t, 124, nil, f.cx, "close", job, "--cmd-id", "before-resume", "--json", "--timeout", "50ms"), "pending", "done", true)
	o, err := newCloseOperation(root, dir, "before-resume")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	if err := awaitFixtureFile(ctx, filepath.Join(o.slot, "terminal.json")); err != nil {
		t.Fatal(err)
	}
	// Model a resume that wins the race for ownership and publishes a new
	// generation before the cleanup worker acquires the owner lock.
	s.State, s.Generation, s.Restarts = "running", 4, 1
	if err := writeFixtureStatus(dir, s); err != nil {
		t.Fatal(err)
	}
	v := expectCloseView(t, cliOutput(t, 1, nil, f.cx, "close", job, "--cmd-id", "before-resume", "--json", "--timeout", "5s"), "superseded", "done", true)
	if v.Generation != 3 {
		t.Fatalf("cleanup receipt incorrectly advanced to resumed generation: %+v", v)
	}
	if _, err := os.Stat(filepath.Join(tmp, "keep")); err != nil {
		t.Fatalf("close touched resumed job: %v", err)
	}
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestClosePreservesSharedCheckoutAndRechecksOnAnonymousClose(t *testing.T) {
	f := newControllerFixture(t)
	root := os.Getenv("CXRUN_STATE")
	input := filepath.Join(f.home, "borrowed-source")
	snapWriteTest(t, filepath.Join(input, "file"), "base\n")
	job := "local:p/shared-source"
	cliOutput(t, 0, nil, f.cx, "run", "local", input, "shared-source", "--cmd", "--", "sh", "-c", "echo changed > file")
	cliOutput(t, 0, nil, f.cx, "wait", job, "--timeout", "30s")
	dir := filepath.Join(root, "p", "shared-source")
	var source config
	if err := readJobConfig(dir, &source); err != nil {
		t.Fatal(err)
	}
	borrower := filepath.Join(root, "p", "borrower")
	c := config{Dir: source.Dir, RunID: "shared", Engine: "codex"}
	s := status{Project: "p", Job: "borrower", Engine: c.Engine, State: "running"}
	if err := register(filepath.Dir(borrower), borrower, c, s); err != nil {
		t.Fatal(err)
	}
	owner := holdFixtureOwner(t, borrower)
	v := expectCloseView(t, cliOutput(t, 0, nil, f.cx, "close", job, "--json"), "complete", "done", true)
	if v.Checkout != "shared" {
		t.Fatalf("source close failed to report active borrower: %+v", v)
	}
	if _, err := os.Stat(filepath.Join(source.Dir, "file")); err != nil {
		t.Fatalf("source close removed shared checkout: %v", err)
	}
	s.RunID, s.State = c.RunID, "done"
	if err := writeFixtureStatus(borrower, s); err != nil {
		t.Fatal(err)
	}
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	gate, err := jobOperationLock(t.Context(), root, "p/shared-source")
	if err != nil {
		t.Fatal(err)
	}
	defer closeBestEffort(gate)
	borrowerJob := "local:p/borrower"
	vBorrower := expectCloseView(t, cliOutput(t, 124, nil, f.cx, "close", borrowerJob, "--json", "--timeout", "100ms"), "pending", "done", true)
	if err = gate.Close(); err != nil {
		t.Fatal(err)
	}
	expectCloseView(t, cliOutput(t, 0, nil, f.cx, "close", borrowerJob, "--json", "--cmd-id", vBorrower.ID), "complete", "done", true)
	v2 := expectCloseView(t, cliOutput(t, 0, nil, f.cx, "close", job, "--json"), "complete", "done", true)
	if v2.ID != v.ID || v2.Checkout != "released" {
		t.Fatalf("anonymous close did not recheck the shared checkout: %+v", v2)
	}
	if _, err = os.Stat(source.Dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unused checkout was not reclaimed: %v", err)
	}
}

func TestCloseConcurrentObserversAndWithdrawnRequest(t *testing.T) {
	for _, withdrawn := range []bool{false, true} {
		name := "concurrent"
		if withdrawn {
			name = "withdrawn"
		}
		t.Run(name, func(t *testing.T) {
			f := newControllerFixture(t)
			root := os.Getenv("CXRUN_STATE")
			dir := filepath.Join(root, "p", name)
			s := status{Project: "p", Job: name, State: "running", Engine: "codex", Generation: 1, Turn: "active", TurnStatus: "inProgress"}
			c := config{RunID: "fixture-run", Engine: s.Engine}
			if err := register(filepath.Dir(dir), dir, c, s); err != nil {
				t.Fatal(err)
			}
			s.RunID = c.RunID
			owner := holdFixtureOwner(t, dir)
			tmp := filepath.Join(dir, jobTempDir)
			snapWriteTest(t, filepath.Join(tmp, "fixture"), "temp")
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			const requestID = "shared-operation"
			args := []string{"close", "local:p/" + name, "--cmd-id", requestID, "--json", "--timeout", "10s", "--turn-id"}
			if withdrawn {
				args = append(args, "old-turn")
			} else {
				args = append(args, s.Turn)
			}
			type result struct {
				data []byte
				err  error
			}
			observers := make(chan result, 2)
			for range cap(observers) {
				go func() {
					data, err := exec.CommandContext(ctx, f.cx, args...).Output()
					observers <- result{data, err}
				}()
			}
			if err := awaitFixtureCondition(ctx, func() (bool, error) {
				mailbox := filepath.Join(dir, "inbox")
				record, err := findMailboxID(mailbox, filepath.Join(mailbox, ".ids", snapSum([]byte(requestID))), requestID)
				return record.Seq != 0, err
			}); err != nil {
				t.Fatal(err)
			}
			r := runner{dir: dir, s: s, c: c, ctx: ctx}
			startFixtureWriter(t, &r)
			if _, taken, err := r.takeMarker("close"); err != nil || taken == withdrawn {
				t.Fatalf("runner close processing = %t, %v", taken, err)
			}
			// Even if a different event ends the job immediately, an earlier
			// explicit withdrawal must not become a successful cleanup request.
			r.s.State, r.closeCompleted = "done", !withdrawn
			if err := r.saveTerminal(); err != nil {
				t.Fatal(err)
			}
			if err := owner.Close(); err != nil {
				t.Fatal(err)
			}
			for range cap(observers) {
				reply := <-observers
				if withdrawn {
					var exit *exec.ExitError
					if !errors.As(reply.err, &exit) || exit.ExitCode() != 1 {
						t.Fatalf("withdrawn close = %s (%v)", reply.data, reply.err)
					}
					var view closeView
					if err := json.Unmarshal(reply.data, &view); err != nil || view.Cleanup != "withdrawn" || view.ID != requestID {
						t.Fatalf("withdrawn close receipt = %s (%v)", reply.data, err)
					}
				} else {
					if reply.err != nil {
						t.Fatalf("concurrent close = %s (%v)", reply.data, reply.err)
					}
					v := expectCloseView(t, reply.data, "complete", "done", true)
					if v.ID != requestID {
						t.Fatalf("concurrent observer saw a different operation: %+v", v)
					}
				}
			}
			if !withdrawn {
				t.Setenv("CXRUN_TURN_ID", "unrelated-turn")
				expectCloseView(t, cliOutput(t, 0, nil, f.cx, "close", "local:p/"+name, "--json", "--cmd-id", requestID), "complete", "done", true)
			}
			tail, err := inboxTail(dir, stateCursor{})
			if err != nil {
				t.Fatal(err)
			}
			defer closeBestEffort(tail)
			if rows, tailErr := tail.Next(); tailErr != nil || len(rows) != 1 || rows[0].ID != requestID {
				t.Fatalf("concurrent observers must publish one marker: %+v (%v)", rows, tailErr)
			}
			if _, err = os.Stat(tmp); withdrawn && err != nil || !withdrawn && !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("unexpected temp state after close: %v", err)
			}
		})
	}
}

func TestControllerCloseSource(t *testing.T) {
	f := newControllerFixture(t)
	const job = "local:p/close-source"
	cliOutput(t, 0, nil, f.cx, "exec", "local", "--tag", "close-source", "--timeout", "30s", "--", "sh", "-c", "while :; do sleep 1; done")
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	dir := filepath.Join(os.Getenv("CXRUN_STATE"), "p", "close-source")
	if err := awaitFixtureCondition(ctx, func() (bool, error) {
		s, _, err := loadJobStatus(dir)
		return s.CommandPID != 0, err
	}); err != nil {
		t.Fatal(err)
	}

	t.Setenv("CX_SESSION", "closing-session")
	args := []string{"close", job, "--cmd-id", "close-source-op"}
	cliOutput(t, 0, nil, f.cx, append(args, "--reason", "stop the fixture")...)
	t.Setenv("CX_SESSION", "retry-session")
	cliOutput(t, 0, nil, f.cx, append(args, "--reason", "retry")...)

	var s status
	if data := cliOutput(t, 0, nil, f.cx, "status", job); json.Unmarshal(data, &s) != nil || s.CloseSource == nil {
		t.Fatalf("status lacks close source: %s", data)
	}
	host, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}
	if source := s.CloseSource; source.Command != "cx close" || source.Host != host || source.Session != "closing-session" || source.Reason != "stop the fixture" {
		t.Fatalf("wrong close source: %+v", source)
	}
	if _, err = time.Parse(time.RFC3339Nano, s.CloseSource.At); err != nil {
		t.Fatal(err)
	}
	var result resultOutput
	if data := cliOutput(t, 0, nil, f.cx, "result", job, "--json"); json.Unmarshal(data, &result) != nil || result.CloseSource == nil || *result.CloseSource != *s.CloseSource {
		t.Fatalf("result lacks original close source: %s", data)
	}
	for _, args := range [][]string{{"result", job, "--full"}, {"ls", "--all"}} {
		if data := cliOutput(t, 0, nil, f.cx, args...); !bytes.Contains(data, []byte("closed by cx close")) ||
			!bytes.Contains(data, []byte("closing-session")) {
			t.Fatalf("%v lacks close source: %s", args, data)
		}
	}
}

func TestLegacyCloseSourceFromTerminalReceipt(t *testing.T) {
	f := newControllerFixture(t)
	dir := filepath.Join(os.Getenv("CXRUN_STATE"), "p", "legacy-close")
	c := config{RunID: "legacy-run", Engine: "codex"}
	s := status{Project: "p", Job: "legacy-close", RunID: c.RunID, State: "waiting", Engine: c.Engine}
	if err := register(filepath.Dir(dir), dir, c, s); err != nil {
		t.Fatal(err)
	}
	marker := stateRecord{Kind: "close", ID: "legacy-request", Value: json.RawMessage(`{"id":"legacy-request","turn_id":""}`)}
	if _, err := appendJobMailbox(t.Context(), dir, "inbox", nil, marker, nil); err != nil {
		t.Fatal(err)
	}
	r := runner{dir: dir, s: s, c: c, ctx: t.Context()}
	startFixtureWriter(t, &r)
	if _, taken, err := r.takeMarker("close"); err != nil || !taken {
		t.Fatalf("take legacy close: %t, %v", taken, err)
	}
	r.s.State, r.closeCompleted = "done", true
	r.s.CloseSource = nil // Match the final status written by an older runner.
	if err := r.saveTerminal(); err != nil {
		t.Fatal(err)
	}
	data := cliOutput(t, 0, nil, f.cx, "status", "local:p/legacy-close")
	if err := json.Unmarshal(data, &s); err != nil || s.CloseSource == nil || *s.CloseSource != *(closeSource{}).knownFields() {
		t.Fatalf("legacy source: %s (%v)", data, err)
	}
}
