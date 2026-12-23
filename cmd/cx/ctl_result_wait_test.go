package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/djylb/timeshim"
)

func TestResultWaitPinsTurn(t *testing.T) {
	for _, tc := range []struct {
		name, state, turn, want string
	}{
		{name: "active", state: "running", want: "second report"},
		{name: "explicit-future", state: "waiting", turn: "3", want: "third report"},
		{name: "interrupted-followup", state: "orphaned"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newControllerFixture(t)
			const id = "p/result-wait"
			s := status{Job: "result-wait", Project: "p", RunID: "fixture", Engine: "codex", State: "waiting"}
			r := waitFixture(t, os.Getenv("CXRUN_STATE"), id, s)
			publish := func(n int64, turn, report string) {
				t.Helper()
				r.s.State, r.s.Finished = "waiting", n
				r.s.Turn, r.s.LastCompleted = turn, turn
				r.s.TurnStatus, r.s.CompletedStatus = "completed", "completed"
				if err := r.publishTurnReport(turn, []byte(report)); err != nil {
					t.Fatal(err)
				}
				if err := r.save(); err != nil {
					t.Fatal(err)
				}
				if _, err := sealTurn(t.Context(), r.dir, r.s, n); err != nil {
					t.Fatal(err)
				}
			}
			publish(1, "first", "first report")
			if tc.state == "orphaned" {
				r.s.State, r.s.Turn, r.s.TurnStatus = tc.state, "second", "inProgress"
				if err := r.saveTerminal(); err != nil {
					t.Fatal(err)
				}
				cliOutput(t, 0, nil, f.cx, "patch", "--since-turn", "1", "--full", "local:"+id)
				cliOutput(t, 44, nil, f.cx, "patch", "--since-turn", "1", "--turn", "2", "local:"+id)
				return
			}
			if tc.state == "running" {
				r.s.State, r.s.Turn, r.s.TurnStatus = tc.state, "second", "inProgress"
				if err := r.save(); err != nil {
					t.Fatal(err)
				}
				cliOutput(t, 0, nil, f.cx, "patch", "--full", "--since-turn", "1", "local:"+id)
				if out := cliOutput(t, 0, nil, f.cx, "result", "--wait", "--full", "--turn", "1", "local:"+id); !bytes.Contains(out, []byte("\nfirst report\n")) {
					t.Fatalf("explicit historical result during the active turn: %q", out)
				}
			}
			// Run the actual node wire protocol through a disposable SSH carrier.
			// Hold the observation until the job has advanced past the target.
			ready := filepath.Join(f.home, "continue")
			requests := filepath.Join(f.home, "requests")
			setupPrefetchSSH(t, f, `
case "$request" in
  *'"observe-result"'*)
    while [ ! -f `+shellQuote(ready)+` ]; do sleep .02; done
    ;;
esac
printf '%s\n' "$request" | `+shellQuote(f.cx)+` node wire
`)
			ctx, cancel := fixtureContext(t)
			defer cancel()
			args := []string{"result", "--wait", "--full", "remote:" + id}
			if tc.turn != "" {
				args = append(args, "--turn", tc.turn)
			}
			cmd := exec.CommandContext(ctx, f.cx, args...)
			var stdout, stderr bytes.Buffer
			cmd.Stdout, cmd.Stderr = &stdout, &stderr
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			done := make(chan struct{})
			var waitErr error
			go func() {
				waitErr = cmd.Wait()
				close(done)
			}()
			t.Cleanup(func() {
				cancel()
				_ = os.WriteFile(ready, nil, 0600)
				<-done
			})
			for {
				b, err := os.ReadFile(requests)
				if err == nil && bytes.Contains(b, []byte(`"observe-result"`)) {
					break
				}
				if err != nil && !os.IsNotExist(err) {
					t.Fatal(err)
				}
				select {
				case <-done:
					t.Fatalf("result exited before completion: %v, stdout=%q stderr=%q", waitErr, &stdout, &stderr)
				default:
				}
				if err := pause(ctx, 10*time.Millisecond); err != nil {
					t.Fatal(err)
				}
			}
			publish(2, "second", "second report")
			publish(3, "third", "third report")
			publish(4, "fourth", "fourth report")
			if err := os.WriteFile(ready, nil, 0600); err != nil {
				t.Fatal(err)
			}
			<-done
			if waitErr != nil || !strings.Contains(stdout.String(), "\n"+tc.want+"\n") || stderr.Len() != 0 {
				t.Fatalf("result = %v, stdout=%q stderr=%q", waitErr, &stdout, &stderr)
			}
		})
	}
}

func TestResultWaitTimeoutAndUnavailableDiagnostics(t *testing.T) {
	f := newControllerFixture(t)
	root := os.Getenv("CXRUN_STATE")
	s := status{Job: "busy", Project: "p", RunID: "fixture", Engine: "codex", State: "running",
		Finished: 1, Turn: "second", TurnStatus: "inProgress", LastCompleted: "first"}
	r := waitFixture(t, root, "p/busy", s)
	if out, diag := cliStreams(t, 124, nil, f.cx, "result", "--wait", "--full", "p/busy", "--timeout", "250ms"); len(out) != 0 || !strings.Contains(diag, "deadline exceeded") {
		t.Fatalf("timeout: stdout=%q stderr=%q", out, diag)
	}
	t.Setenv("CXRUN_MONITOR_TIMEOUT", "250ms")
	cliOutput(t, 124, nil, f.cx, "result", "--wait", "--turn", "3", "p/busy")
	t.Setenv("CXRUN_MONITOR_TIMEOUT", "")
	if out, diag := cliStreams(t, 44, nil, f.cx, "result", "--full", "p/busy"); len(out) != 0 || !strings.Contains(diag, "turn 2 not sealed yet") {
		t.Fatalf("unsealed current turn: stdout=%q stderr=%q", out, diag)
	}
	r.s.State, r.s.Turn, r.s.TurnStatus = "waiting", "first", "completed"
	if err := r.save(); err != nil {
		t.Fatal(err)
	}
	if out, diag := cliStreams(t, 44, nil, f.cx, "result", "--full", "p/busy"); len(out) != 0 || !strings.Contains(diag, "turn 1 report missing") {
		t.Fatalf("missing report: stdout=%q stderr=%q", out, diag)
	}
	r.s.State = "done"
	if err := r.saveTerminal(); err != nil {
		t.Fatal(err)
	}
	if out, diag := cliStreams(t, 44, nil, f.cx, "result", "--wait", "--turn", "3", "p/busy"); len(out) != 0 || !strings.Contains(diag, "turn 3") || !strings.Contains(diag, "done") {
		t.Fatalf("future turn after terminal state: stdout=%q stderr=%q", out, diag)
	}
	if out, diag := cliStreams(t, 44, nil, f.cx, "node", "result-download", "p/busy", s.RunID, "1", "0"); len(out) != 0 || !strings.Contains(diag, "seal result turn: turn 1 report missing") {
		t.Fatalf("node missing report: stdout=%q stderr=%q", out, diag)
	}
}

func TestInterruptedWorktreePatchAfterSealedTurn(t *testing.T) {
	f := newControllerFixture(t)
	ctx := snapTestCtx(t)
	app := snapWorkspaceFixture(t, ctx)
	t.Setenv("GOWORK", filepath.Join(app, "go.work"))
	_, manifest, err := Freeze(ctx, app, FreezeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	const id, addr = "p/recover", "local:p/recover"
	root := os.Getenv("CXRUN_STATE")
	r := waitFixture(t, root, id, status{Project: "p", Job: "recover", RunID: "run", Engine: "codex", Thread: "thread",
		State: "waiting", Finished: 1, Turn: "first", LastCompleted: "first", CompletedStatus: "completed"})
	work := filepath.Join(root, ".work", filepath.FromSlash(id))
	checkout, err := Materialize(ctx, work, manifest, "")
	if err != nil {
		t.Fatal(err)
	}
	snapWriteTest(t, filepath.Join(work, "request.json"), "{}")
	if err = r.publishTurnReport("first", []byte("sealed report")); err != nil {
		t.Fatal(err)
	}
	if _, err = sealTurn(ctx, r.dir, r.s, 1); err != nil {
		t.Fatal(err)
	}
	snapWriteTest(t, filepath.Join(checkout.Source, "state"), "partial second turn\n")
	snapWriteTest(t, filepath.Join(work, "work", "tree", "library", "new"), "library edit\n")
	r.s.State, r.s.Turn, r.s.TurnStatus = "failed", "second", "inProgress"
	if err = r.saveTerminal(); err != nil {
		t.Fatal(err)
	}
	if out, diag := cliStreams(t, 44, nil, f.cx, "result", addr, "--turn", "2"); len(out) != 0 || !strings.Contains(diag, "cx patch ") {
		t.Fatalf("unsealed second turn: stdout=%s stderr=%s", out, diag)
	}
	if patch := cliOutput(t, 0, nil, f.cx, "patch", addr, "--refresh", "--repo", "app", "--full"); !bytes.Contains(patch, []byte("+partial second turn")) || bytes.Contains(patch, []byte("library edit")) {
		t.Fatalf("wrong member patch: %s", patch)
	}
	if out := cliOutput(t, 0, nil, f.cx, "patch", addr, "--refresh"); !bytes.Contains(out, []byte("# repo: library")) {
		t.Fatalf("missing repository in summary: %s", out)
	}
	if out := cliOutput(t, 0, nil, f.cx, "result", addr, "--turn", "1", "--refresh", "--full"); !bytes.Contains(out, []byte("sealed report")) {
		t.Fatalf("sealed first turn: %s", out)
	}
	if _, err = os.Stat(filepath.Join(work, "result", "turn-2")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected second turn archive: %v", err)
	}
	if out, diag := cliStreams(t, 44, nil, f.cx, "node", "worktree-patch", id, "run", "555", "second", "app", "true"); len(out) != 0 || !strings.Contains(diag, "job changed") {
		t.Fatalf("stale worktree request: stdout=%s stderr=%s", out, diag)
	}
}

func TestReleasedFirstTurnWorktreePatch(t *testing.T) {
	f := newControllerFixture(t)
	const id, addr = "p/released", "local:p/released"
	s := status{Project: "p", Job: "released", RunID: "run", Engine: "codex", Thread: "thread", State: "failed", Turn: "first", TurnStatus: "inProgress"}
	r := waitFixture(t, os.Getenv("CXRUN_STATE"), id, s)
	if err := r.saveTerminal(); err != nil {
		t.Fatal(err)
	}
	out, diag := cliStreams(t, 44, nil, f.cx, "patch", addr, "--refresh", "--full")
	if len(out) != 0 || !strings.Contains(diag, "no retained snapshot worktree") {
		t.Fatalf("missing workspace: stdout=%s stderr=%s", out, diag)
	}
	// Legacy close saved the initial diff as turn-0 before releasing the checkout.
	archive := filepath.Join(r.dir, "result", "turn-0")
	snapWriteTest(t, filepath.Join(archive, "initial.patch"), "+legacy edit\n")
	snapWriteTest(t, filepath.Join(archive, "result.json"), `{"turn":0,"repositories":[{"path":"app","patch":"initial.patch"}]}`)
	patch := cliOutput(t, 0, nil, f.cx, "patch", addr, "--refresh", "--repo", "app", "--full")
	if !bytes.Contains(patch, []byte("+legacy edit")) {
		t.Fatalf("archived patch: %s", patch)
	}
	cliOutput(t, 44, nil, f.cx, "result", addr, "--refresh", "--turn", "1")
}

func TestResultWaitBoundsSealing(t *testing.T) {
	f := newControllerFixture(t)
	s := status{Job: "sealing", Project: "p", RunID: "fixture", Engine: "codex", State: "waiting",
		Finished: 1, Turn: "first", LastCompleted: "first", TurnStatus: "completed", CompletedStatus: "completed"}
	r := waitFixture(t, os.Getenv("CXRUN_STATE"), "p/sealing", s)
	if err := r.publishTurnReport("first", []byte("first report")); err != nil {
		t.Fatal(err)
	}
	base := filepath.Join(r.dir, "result")
	if err := os.Mkdir(base, 0700); err != nil {
		t.Fatal(err)
	}
	lock, err := lockPath(filepath.Join(base, ".lock"), os.O_CREATE)
	if err != nil || lock == nil {
		t.Fatalf("hold result lock: %v, %v", lock, err)
	}
	defer closeBestEffort(lock)
	dest, err := resultDest("local", "p/sealing", s.RunID, "1")
	if err != nil {
		t.Fatal(err)
	}
	_ = expireResultOperation(t, dest+".part", 9, "--wait", "--full", "local:p/sealing")
	if err = lock.Close(); err != nil {
		t.Fatal(err)
	}
	if out := cliOutput(t, 0, nil, f.cx, "result", "--wait", "--full", "p/sealing", "--timeout", "2m"); !bytes.Contains(out, []byte("\nfirst report\n")) {
		t.Fatalf("idle result did not seal the latest completion: %q", out)
	}
}

func TestResultSealsInPlaceTurnBeforeNodeContinuation(t *testing.T) {
	f := newControllerFixture(t)
	h := newRuns(t, "question")
	const id = "p/in-place"
	done := h.start(id, "--idle-exit", "2m")
	h.await(id, func(s status) bool { return s.State == "waiting" && s.Finished == 1 })
	// Send directly to the node to exercise the runner without controller-side sealing.
	cliOutput(t, 0, nil, f.cx, "node", "say", "--job", id, "second round")
	h.await(id, func(s status) bool { return s.State == "waiting" && s.Finished == 2 })
	out := cliOutput(t, 0, nil, f.cx, "result", "local:"+id, "--wait", "--full", "--turn", "1")
	if !bytes.Contains(out, []byte("STATUS: QUESTION\nNext?")) {
		t.Fatalf("wrong historical result: %q", out)
	}
	if err := h.ctl("close", id); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestResultDownloadDeadline(t *testing.T) {
	f := newControllerFixture(t)
	entered := filepath.Join(f.home, "download-started")
	s := status{Job: "result-deadline", Project: "p", RunID: "run", Engine: "codex", State: "waiting",
		Finished: 1, Turn: "first", LastCompleted: "first", TurnStatus: "completed", CompletedStatus: "completed"}
	r := waitFixture(t, os.Getenv("CXRUN_STATE"), "p/result-deadline", s)
	if err := r.publishTurnReport("first", []byte("completed before download")); err != nil {
		t.Fatal(err)
	}
	setupPrefetchSSH(t, f, `
case "$request" in
  *'"result-download"'*)
    if [ ! -f `+shellQuote(entered)+` ]; then
      touch `+shellQuote(entered)+`
      exec sleep 60
    fi
    ;;
esac
`+"printf '%s\\n' \"$request\" | "+shellQuote(f.cx)+` node wire
`)
	err := expireResultOperation(t, entered, 9, "remote:p/result-deadline", "--wait", "--turn", "1", "--full")
	retry := "cx result 'remote:p/result-deadline' --turn 1 --run-id 'run' --full"
	if !strings.Contains(err.Error(), "prepare result archive") || !strings.Contains(err.Error(), retry) ||
		strings.Contains(err.Error(), "waiting for SSH session") {
		t.Fatalf("timeout did not identify the pinned retry: %v", err)
	}
	out, diag := cliStreams(t, 2, nil, f.cx, "result", "remote:p/result-deadline", "--run-id", "replaced-run", "--turn", "1")
	if len(out) != 0 || !strings.Contains(diag, "job directory or run changed") {
		t.Fatalf("pinned retry accepted a different run: stdout=%q stderr=%q", out, diag)
	}
	out = cliOutput(t, 0, nil, f.cx, "result", "remote:p/result-deadline", "--run-id", s.RunID, "--turn", "1", "--full")
	if !bytes.Contains(out, []byte("completed before download")) {
		t.Fatalf("pinned retry lost the report: %q", out)
	}
	marker, before, err := resultMarkerSnapshot("remote", "p/result-deadline")
	if err != nil {
		t.Fatal(err)
	}
	if err = publishResultMarker(t.Context(), marker, before, "replacement", 1); err != nil {
		t.Fatal(err)
	}
	out = cliOutput(t, 0, nil, f.cx, "result", "remote:p/result-deadline", "--run-id", s.RunID, "--turn", "1", "--path")
	if !strings.Contains(string(out), filepath.Join(s.RunID, "result", "turn-1")) {
		t.Fatalf("pinned cache lookup used the replacement marker: %q", out)
	}
}

func TestResultRetriesInterruptedTransportForSameCommandTurn(t *testing.T) {
	for _, phase := range []string{"before archive", "during download", "relay idle"} {
		t.Run(phase, func(t *testing.T) {
			f := newControllerFixture(t)
			executions := filepath.Join(f.home, "executions")
			cliOutput(t, 7, nil, f.cx, "exec", "local", "--tag", "download", "--wait", "--",
				"sh", "-c", "echo once >> "+shellQuote(executions)+"; echo output; exit 7")
			dir, err := jobDir(os.Getenv("CXRUN_STATE"), "p/download")
			if err != nil {
				t.Fatal(err)
			}
			var s status
			if err = loadJobStatusInto(dir, &s); err != nil {
				t.Fatal(err)
			}
			if _, err = sealTurn(t.Context(), dir, s, 1); err != nil {
				t.Fatal(err)
			}
			marker := shellQuote(filepath.Join(f.home, "dropped"))
			node := "printf '%s\\n' \"$request\" | " + shellQuote(f.cx) + " node wire"
			config := "[hosts.remote]\nssh='worker'\ncx='" + f.cx + "'\n"
			failure, offset := "printf 'Connection timed out during banner exchange\\n' >&2", "0"
			switch phase {
			case "during download":
				failure = node + " | { IFS= read -r size; printf '%s\\n' \"$size\"; dd bs=1 count=30 2>/dev/null; }; printf 'Connection reset\\n' >&2"
				offset = "30"
			case "relay idle":
				config += "via='relay'\n[hosts.relay]\nssh='relay'\ncx='" + f.cx + "'\n"
				t.Setenv("CX_TRANSFER_IDLE", "1")
				failure = "printf 'cx-wire: ready\\n' >&2; exec sleep 60"
			}
			snapWriteTest(t, filepath.Join(f.home, ".config", "cx", "hosts.toml"), config)
			t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
			script := `#!/bin/sh
while [ "$#" -gt 0 ] && [ "$1" != -- ]; do shift; done
shift
if [ "$1" = relay ]; then
  shift
  exec /bin/sh -c "$1"
fi
IFS= read -r request || :
printf '%s\n' "$request" >> ` + shellQuote(filepath.Join(f.home, "requests")) + `
case "$request" in
  *'"result-download"'*)
    if [ ! -f ` + marker + ` ]; then
      touch ` + marker + `
      ` + failure + `
      exit 255
    fi
    ;;
esac
` + node + "\n"
			if err = os.WriteFile(filepath.Join(f.home, "ssh"), []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			out, diag := cliStreams(t, 7, nil, f.cx, "result", "remote:p/download", "--log", "--exit-code")
			if string(out) != "output\n" || !strings.Contains(diag, "command exit code 7") {
				t.Fatalf("result stdout=%q stderr=%q", out, diag)
			}
			requests, err := os.ReadFile(filepath.Join(f.home, "requests"))
			if err != nil {
				t.Fatal(err)
			}
			var downloads []string
			for _, line := range strings.Split(string(requests), "\n") {
				if strings.Contains(line, `"result-download"`) {
					downloads = append(downloads, line)
				}
			}
			prefix := `"result-download","p/download","` + s.RunID + `","1","`
			if len(downloads) != 2 || !strings.Contains(downloads[0], prefix+`0","details"`) ||
				!strings.Contains(downloads[1], prefix+offset+`","details"`) {
				t.Fatalf("result attempts changed job, turn or offset: %s", requests)
			}
			if count, err := os.ReadFile(executions); err != nil || string(count) != "once\n" {
				t.Fatalf("command execution history=%q err=%v", count, err)
			}
		})
	}
}

func TestResultReportsPackingAndDownloadFailures(t *testing.T) {
	f := newControllerFixture(t)
	s := status{Job: "stage", Project: "p", RunID: "stage-run", State: "waiting", Engine: "codex",
		Finished: 1, Turn: "one", LastCompleted: "one", TurnStatus: "completed"}
	r := waitFixture(t, os.Getenv("CXRUN_STATE"), "p/stage", s)
	if err := r.publishTurnReport("one", []byte("completed")); err != nil {
		t.Fatal(err)
	}
	folder, err := sealTurn(t.Context(), r.dir, r.s, 1)
	if err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(folder, "unexpected-link")
	if err = os.Symlink("last.md", link); err != nil {
		t.Fatal(err)
	}
	args := []string{"node", "result-download", "p/stage", s.RunID, "1", "0"}
	out, diag := cliStreams(t, 1, nil, f.cx, args...)
	if len(out) != 0 || !strings.Contains(diag, "pack result archive: unexpected result entry") {
		t.Fatalf("packing failure stdout=%q stderr=%q", out, diag)
	}
	if err = os.Remove(link); err != nil {
		t.Fatal(err)
	}
	args[5] = "999999"
	out, diag = cliStreams(t, 1, nil, f.cx, args...)
	if len(out) != 0 || !strings.Contains(diag, "download result archive: invalid result offset") {
		t.Fatalf("download failure stdout=%q stderr=%q", out, diag)
	}
}

func TestResultStatusDeadlineWithoutWait(t *testing.T) {
	f := newControllerFixture(t)
	entered := filepath.Join(f.home, "status-started")
	setupPrefetchSSH(t, f, `
case "$request" in
  *'"status"'*)
    touch `+shellQuote(entered)+`
    exec sleep 60
    ;;
  *) exit 2 ;;
esac
`)
	_ = expireResultOperation(t, entered, 124, "remote:p/result-status")
}

func TestResultStatusIdleTimeout(t *testing.T) {
	f := newControllerFixture(t)
	t.Setenv("CX_TRANSFER_IDLE", "120")
	setupPrefetchSSH(t, f, `exec sleep 60`)
	ctx, cancel := fixtureContext(t)
	defer cancel()
	start := time.Now()
	clock := timeshim.NewFake(start)
	done := make(chan error, 1)
	go func() {
		done <- dispatch(clockContext(ctx, clock), []string{"result", "remote:p/idle", "--timeout", "10m"})
	}()
	if err := clock.WaitDeadline(ctx, start.Add(120*time.Second)); err != nil {
		t.Fatal(err)
	}
	clock.Advance(120 * time.Second)
	select {
	case err := <-done:
		if !errors.Is(err, ctlExit(9)) || !strings.Contains(err.Error(), "look up result status:") || !strings.Contains(err.Error(), "no progress") {
			t.Fatalf("status idle timeout = %v", err)
		}
	case <-ctx.Done():
		t.Fatal("status lookup ignored the idle timeout", ctx.Err())
	}
}

func expireResultOperation(t *testing.T, started string, want ctlExit, args ...string) error {
	t.Helper()
	ctx, cancel := fixtureContext(t)
	defer cancel()
	const limit = time.Minute
	clock := timeshim.NewFake(time.Now())
	done := make(chan error, 1)
	startCtx, stopWaitingForStart := context.WithCancel(ctx)
	defer stopWaitingForStart()
	go func() {
		defer stopWaitingForStart()
		args = append([]string{"result", "--timeout", limit.String()}, args...)
		done <- dispatch(clockContext(ctx, clock), args)
	}()
	if err := awaitFixtureFile(startCtx, started); err != nil {
		select {
		case resultErr := <-done:
			t.Fatalf("result returned before starting the operation: %v", resultErr)
		default:
			t.Fatal(err)
		}
	}
	clock.Advance(limit)
	select {
	case err := <-done:
		if !errors.Is(err, want) || want == 9 && !strings.Contains(err.Error(), "context deadline exceeded") {
			t.Fatalf("result timeout = %v, want exit %d", err, want)
		}
		return err
	case <-ctx.Done():
		t.Fatal("operation ignored the result deadline", ctx.Err())
	}
	return nil
}

func TestResultCollectionLimit(t *testing.T) {
	for _, explicit := range []bool{false, true} {
		name := "default"
		if explicit {
			name = "override"
		}
		t.Run(name, func(t *testing.T) {
			f := newControllerFixture(t)
			t.Setenv("CXRUN_MONITOR_TIMEOUT", "24h")
			t.Setenv("CX_TRANSFER_IDLE", "86400")
			entered := filepath.Join(f.home, "download-started")
			setupPrefetchSSH(t, f, `
case "$request" in
  *'"status"'*)
    printf '%s\n' '{"run_id":"run","completed_turns":1,"state":"done","last_completed_turn_id":"first"}'
    ;;
  *'"result-download"'*)
    touch `+shellQuote(entered)+`
    exec sleep 60
    ;;
  *) exit 2 ;;
esac
`)
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			start := time.Now()
			clock := timeshim.NewFake(start)
			args := []string{"result", "remote:p/result-limit"}
			limit := collectLimit
			if explicit {
				limit = 2 * collectLimit
				args = append(args, "--timeout", limit.String())
			}
			done := make(chan error, 1)
			runCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
			finished := make(chan struct{})
			defer func() {
				stop()
				<-finished
			}()
			startCtx, stopWaiting := context.WithCancel(ctx)
			defer stopWaiting()
			go func() {
				defer close(finished)
				defer stopWaiting()
				done <- controller(clockContext(runCtx, clock), args)
			}()
			if err := awaitFixtureFile(startCtx, entered); err != nil {
				select {
				case resultErr := <-done:
					t.Fatalf("result returned before starting download: %v", resultErr)
				default:
					t.Fatal(err)
				}
			}
			deadlines := clock.Deadlines()
			if !slices.Contains(deadlines, start.Add(limit)) {
				t.Errorf("deadlines = %v, want collection deadline %v", deadlines, start.Add(limit))
			}
			if explicit {
				requests, err := os.ReadFile(filepath.Join(f.home, "requests"))
				if err != nil {
					t.Fatal(err)
				}
				lines := strings.Split(strings.TrimSpace(string(requests)), "\n")
				var request invocation
				if err := json.Unmarshal([]byte(lines[len(lines)-1]), &request); err != nil {
					t.Fatal(err)
				}
				if request.Budget <= collectLimit {
					t.Errorf("wire budget = %v, want more than default %v", request.Budget, collectLimit)
				}
			}
			clock.Advance(limit)
			select {
			case err := <-done:
				if !errors.Is(err, ctlExit(9)) || !strings.Contains(err.Error(), "deadline exceeded") {
					t.Fatalf("collection timeout = %v, want exit 9 with deadline reason", err)
				}
			case <-ctx.Done():
				t.Fatal("collection ignored its deadline", ctx.Err())
			}
		})
	}
}

func TestSealWaitsForConcurrentSeal(t *testing.T) {
	newControllerFixture(t)
	root := os.Getenv("CXRUN_STATE")
	const id = "p/busy-seal"
	s := status{Project: "p", Job: "busy-seal", RunID: "run", Engine: "codex", Thread: "thread",
		State: "waiting", Finished: 1, Turn: "one", LastCompleted: "one", CompletedStatus: "completed"}
	r := waitFixture(t, root, id, s)
	if err := r.publishTurnReport("one", []byte("report")); err != nil {
		t.Fatal(err)
	}
	work, err := workDir(r.dir, s)
	if err != nil {
		t.Fatal(err)
	}
	base := filepath.Join(work, "result")
	if err = os.MkdirAll(base, 0700); err != nil {
		t.Fatal(err)
	}
	held, err := lockPath(filepath.Join(base, ".lock"), os.O_CREATE)
	if err != nil || held == nil {
		t.Fatalf("hold seal lock: %v", err)
	}
	ctx, cancel := fixtureContext(t)
	defer cancel()
	start := time.Unix(1000, 0)
	clock := timeshim.NewFake(start)
	done := make(chan error, 1)
	go func() {
		_, sealErr := sealTurn(clockContext(ctx, clock), r.dir, s, 1)
		done <- sealErr
		cancel() // Also wake the clock waiter if sealing returns early.
	}()
	// The collection deadline is also pending. Wait for the lock poll itself
	// before advancing time, then for a new poll while the lock is still held.
	const poll = 20 * time.Millisecond
	if err = clock.WaitDeadline(ctx, start.Add(poll)); err == nil {
		clock.Advance(10 * time.Second) // Outlast the old fixed lock wait.
		err = clock.WaitDeadline(ctx, clock.Now().Add(poll))
	}
	closeBestEffort(held)
	if err != nil {
		select {
		case sealErr := <-done:
			t.Fatalf("seal returned while another seal held the lock: %v", sealErr)
		default:
			t.Fatal(err)
		}
	}
	clock.Advance(poll)
	if err = <-done; err != nil {
		t.Fatalf("seal after concurrent seal: %v", err)
	}
}

func TestResultWaitRegistrationMiss(t *testing.T) {
	for _, tc := range []struct {
		name, run string
		code      int
	}{
		{"recovered", "run", 0}, {"replaced", "next", 2}, {"missing", "", 11}, {"no-receipt", "", 11},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newControllerFixture(t)
			const id = "p/check"
			t.Setenv("CX_DEFAULT_HOST", "local")
			t.Setenv("RECHECK_RUN", tc.run)
			setupPrefetchSSH(t, f, `
case "$request" in
 *'"status","--job","p/check"'*)
   if [ ! -e "$HOME/checked" ] || [ -z "$RECHECK_RUN" ]; then
     touch "$HOME/checked"
     echo '{"job":"check","status":"not_registered"}'
     exit 11
   fi
   printf '{"job":"check","engine":"cmd","run_id":"%s","status":"done","completed_turns":1,"last_completed_turn_id":"1","turn_id":"1"}\n' "$RECHECK_RUN" ;;
 *'"result-download","p/check","run","1","0","summary"'*)
   echo '{"job":"p/check","engine":"cmd","run_id":"run","turn_id":"1","turn":1,"exit_code":0,"report":"ok","diffstat":""}' ;;
 *) exit 3 ;;
esac
`)
			if err := rememberRoute(id, "remote"); err != nil {
				t.Fatal(err)
			}
			wantCalls := 2
			if tc.name != "no-receipt" {
				dir, err := submissionDir("remote", id)
				if err != nil {
					t.Fatal(err)
				}
				snapWriteTest(t, filepath.Join(dir, "submission.json"), `{"job":"check","project":"p","host":"remote","status":"submitted","run_id":"run"}`)
			} else {
				wantCalls = 1
			}
			out, diag := cliStreams(t, tc.code, nil, f.cx, "result", id, "--summary", "--wait")
			requests, err := os.ReadFile(filepath.Join(f.home, "requests"))
			if err != nil || bytes.Count(requests, []byte(`"status","--job"`)) != wantCalls {
				t.Fatalf("requests: %s (%v)", requests, err)
			}
			switch tc.code {
			case 0:
				var got commandSummary
				if err = json.Unmarshal(out, &got); err != nil || got.RunID != "run" || got.Report != "ok" {
					t.Fatalf("summary: %s %s", out, diag)
				}
			case 2:
				if len(out) != 0 || !strings.Contains(diag, errJobReplaced.Error()) {
					t.Fatalf("replacement: %s %s", out, diag)
				}
			case 11:
				if !json.Valid(out) || !bytes.Contains(out, []byte("not_registered")) || !strings.Contains(diag, "cx result 'remote:p/check' --summary --wait") {
					t.Fatalf("missing: %s %s", out, diag)
				}
			}
		})
	}
}
