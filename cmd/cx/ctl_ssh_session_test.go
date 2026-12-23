//go:build darwin || linux

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/djylb/timeshim"
)

func TestSSHSessionHolder(t *testing.T) {
	id := os.Getenv("CX_TEST_SSH_SESSION")
	if id == "" {
		return
	}
	if id == "abandon" {
		// Exit without closing any descriptors to exercise OS lock cleanup.
		master := fixtureMaster(t, t.Context(), "worker")
		slots := reserveSSHTestSlots(t, t.Context(), master, sshSessionSlots, false)
		if len(slots) == sshSessionSlots {
			os.Exit(7)
		}
	}
	h := endpoint{SSH: "worker", CX: "cx"}
	_, err := h.runIdle(t.Context(), io.Discard, "wait-poll", id)
	if err != nil {
		t.Fatal(err)
	}
}

func TestSSHSessionAdmissionAcrossProcesses(t *testing.T) {
	dir := sshRecoveryFixture(t, `
case "$*" in
  *watch-wire*)
    IFS= read -r request
    id=$(printf '%s' "$request" | sed 's/.*"wait-poll","\([^"]*\)".*/\1/')
    if [ "$id" != "queued" ]; then
      touch "$CX_SSH_FIXTURE/$id.started"
      while [ ! -f "$CX_SSH_FIXTURE/$id.finish" ]; do sleep .02; done
    fi
    ;;
  *)
    if [ "${CX_SSH_HOLD:-}" = yes ]; then
      exec sleep 30
    fi
    ;;
esac
printf 'ok\n'
`)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	type holder struct {
		id   string
		done chan error
	}
	var holders []holder
	defer func() {
		for _, h := range holders {
			_ = os.WriteFile(filepath.Join(dir, h.id+".finish"), nil, 0600)
		}
		for _, h := range holders {
			if err := <-h.done; err != nil {
				t.Errorf("session holder %s: %v", h.id, err)
			}
		}
	}()
	for i := range sshSessionSlots - sshQuerySlots {
		id := fmt.Sprintf("holder-%d", i)
		child := exec.CommandContext(ctx, exe, "-test.run=^TestSSHSessionHolder$")
		child.Env = append(os.Environ(), "CX_TEST_SSH_SESSION="+id)
		child.Stderr = os.Stderr
		if err := child.Start(); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- child.Wait() }()
		holders = append(holders, holder{id, done})
	}
	for _, h := range holders {
		if err := awaitFixtureFile(ctx, filepath.Join(dir, h.id+".started")); err != nil {
			t.Fatal(err)
		}
	}

	h := endpoint{SSH: "worker", CX: "cx"}
	assertQueued := func(op string, args ...string) {
		t.Helper()
		before, err := os.ReadFile(filepath.Join(dir, "worker.paths"))
		if err != nil {
			t.Fatal(err)
		}
		queued, stop := context.WithTimeout(ctx, 175*time.Millisecond)
		defer stop()
		_, err = h.invoke(queued, time.Second, false, append([]string{op}, args...)...)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("%s did not wait for its own deadline: %v", op, err)
		}
		after, err := os.ReadFile(filepath.Join(dir, "worker.paths"))
		if err != nil || !bytes.Equal(before, after) {
			t.Fatalf("queued %s started SSH: %v, before %q, after %q", op, err, before, after)
		}
	}
	assertQueued("wait-poll", "queued")

	// Two ordinary queries can start while every observation slot is occupied.
	for range sshQuerySlots {
		queryCtx, stop := context.WithCancel(ctx)
		cmd, err := h.transportCommand(queryCtx, []string{"version"}, 0)
		if err != nil {
			stop()
			t.Fatal(err)
		}
		cmd.Env = append(os.Environ(), "CX_SSH_HOLD=yes")
		if err := cmd.startTransport(); err != nil {
			stop()
			t.Fatal(err)
		}
		// Hold every admitted query until the test ends.
		t.Cleanup(func() {
			stop()
			_ = cmd.waitTransport()
		})
	}
	// Wait for both admitted queries to enter the fixture before checking
	// that the next query never launches an SSH client.
	for {
		b, err := os.ReadFile(filepath.Join(dir, "worker.paths"))
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Count(b, []byte("\n")) == sshSessionSlots {
			break
		}
		if err := pause(ctx, 10*time.Millisecond); err != nil {
			t.Fatal(err)
		}
	}
	assertQueued("version")

	// An independent SSH target still owns its full capacity.
	other := endpoint{SSH: "other", CX: "cx"}
	if diag, err := other.runIdle(ctx, io.Discard, "version"); err != nil {
		t.Fatalf("different connection blocked: %v %s", err, diag)
	}
}

func reserveSSHTestSlots(t *testing.T, ctx context.Context, master sshMaster, n int, long bool) []*os.File {
	t.Helper()
	var slots []*os.File
	for range n {
		slot, err := master.acquireSession(ctx, long)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { closeBestEffort(slot) })
		slots = append(slots, slot)
	}
	return slots
}

func TestResultSSHSessionDeadline(t *testing.T) {
	for _, tc := range []struct {
		name, status, mode string
		want               error
	}{
		{"observation", `{"run_id":"run","status":"running"}`, "--full", context.DeadlineExceeded},
		{"download", `{"run_id":"run","status":"waiting","completed_turns":1,"last_completed_turn_id":"first"}`, "--full", ctlExit(9)},
		{"summary", `{"run_id":"run","engine":"cmd","status":"done","completed_turns":1,"last_completed_turn_id":"1"}`, "--summary", ctlExit(9)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newControllerFixture(t)
			setupPrefetchSSH(t, f, "printf '%s\\n' "+shellQuote(tc.status)+"\n")
			ctx, cancel := fixtureContext(t)
			defer cancel()
			master := fixtureMaster(t, ctx, "fixture")
			reserveSSHTestSlots(t, ctx, master, sshSessionSlots-sshQuerySlots, true)

			start := time.Now()
			clock := timeshim.NewFake(start)
			args := []string{"result", "remote:p/busy", "--turn", "1", tc.mode, "--timeout", "1m"}
			if errors.Is(tc.want, context.DeadlineExceeded) {
				args = append(args, "--wait")
			}
			done := make(chan error, 1)
			go func() {
				done <- controller(clockContext(ctx, clock), args)
			}()
			// Wait for the reserved short query to finish and the long call to queue.
			if err := clock.WaitDeadline(ctx, start.Add(sshSessionPollInterval)); err != nil {
				t.Fatal(err)
			}
			clock.Advance(time.Minute)
			select {
			case err := <-done:
				if !errors.Is(err, tc.want) || !strings.Contains(err.Error(), "waiting for SSH session") ||
					!strings.Contains(err.Error(), "cx wait --any") {
					t.Fatalf("result waiting for an SSH slot: %v", err)
				}
				if errors.Is(tc.want, ctlExit(9)) && !strings.Contains(err.Error(), "cx result 'remote:p/busy' --turn 1 --run-id 'run' "+tc.mode) {
					t.Fatalf("missing pinned retry: %v", err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			requests, err := os.ReadFile(filepath.Join(f.home, "requests"))
			if err != nil || bytes.Count(requests, []byte("\n")) != 1 || !bytes.Contains(requests, []byte(`"status"`)) {
				t.Fatalf("expected only the status request, got %q (%v)", requests, err)
			}
		})
	}
}

func TestSSHSessionReleasedAfterFailure(t *testing.T) {
	dir := sshRecoveryFixture(t, "exit 7\n")
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	h := endpoint{SSH: "worker", CX: "cx"}
	master := fixtureMaster(t, ctx, h.SSH)
	reserveSSHTestSlots(t, ctx, master, sshSessionSlots-1, false)
	cmd, err := h.transportCommand(ctx, []string{"version"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	cmd.Path = filepath.Join(dir, "missing")
	if err = cmd.runTransport(); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected start failure, got %v", err)
	}
	r, err := h.invoke(ctx, time.Second, false, "version")
	if err != nil || r.code != 7 {
		t.Fatalf("session after start failure: %+v %v", r, err)
	}
	// A child exit also frees the only available slot.
	reserveSSHTestSlots(t, ctx, master, 1, false)
}

func TestSSHSessionReleasedOnProcessExit(t *testing.T) {
	sshRecoveryFixture(t, "exit 0\n")
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	h := endpoint{SSH: "worker", CX: "cx"}
	fixtureMaster(t, ctx, h.SSH)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	child := exec.CommandContext(ctx, exe, "-test.run=^TestSSHSessionHolder$")
	child.Env = append(os.Environ(), "CX_TEST_SSH_SESSION=abandon")
	if err = child.Run(); err == nil {
		t.Fatal("expected subprocess to exit with locks held")
	}
	if ex, ok := errors.AsType[*exec.ExitError](err); !ok || ex.ExitCode() != 7 {
		t.Fatal(err)
	}
	reserveSSHTestSlots(t, ctx, fixtureMaster(t, ctx, h.SSH), sshSessionSlots, false)
}

func TestSSHSessionStdioCancellationAfterChildExit(t *testing.T) {
	dir := sshRecoveryFixture(t, "exit 7\n")
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	attempt, cancel := context.WithCancel(ctx)
	defer cancel()
	h := endpoint{SSH: "worker", CX: "cx"}
	master := fixtureMaster(t, ctx, h.SSH)
	reserveSSHTestSlots(t, ctx, master, sshSessionSlots-1, false)
	cmd, err := h.transportCommand(attempt, []string{"task-receive"}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	rd, wr := io.Pipe()
	defer closeBestEffort(wr)
	cmd.Stdin = rd
	var diag bytes.Buffer
	done := make(chan error, 1)
	go func() { done <- cmd.run(attempt, cancel, io.Discard, &diag) }()
	if err := awaitFixtureFile(ctx, filepath.Join(dir, "worker.paths")); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled stdio reported %v", err)
		}
	case <-ctx.Done():
		t.Fatal("stdio cancellation did not unblock transport")
	}
	reserveSSHTestSlots(t, ctx, master, 1, false)
}

func TestSSHSessionFallbackRequiresOptionRejection(t *testing.T) {
	rejected := "command-line: line 0: Bad configuration option: ControlMaster\n"
	if !masterOptionsRejected("windows", rejected) {
		t.Fatal("SSH option rejection did not enable fallback")
	}
	for _, diag := range []string{
		"mux_client_request_session: session request failed: Session open refused by peer",
		wireHopReady + rejected,
	} {
		if masterOptionsRejected("windows", diag) {
			t.Fatalf("diagnostic could replay an RPC: %q", diag)
		}
	}
}

func TestSSHSessionWaitUsesCurrentGeneration(t *testing.T) {
	sshRecoveryFixture(t, "printf 'ok\\n'\n")
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	h := endpoint{SSH: "worker", CX: "cx"}
	master := fixtureMaster(t, ctx, h.SSH)
	reserveSSHTestSlots(t, ctx, master, sshSessionSlots, false)
	cmd, err := h.transportCommand(ctx, []string{"version"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := master.retire(ctx); err != nil {
		t.Fatal(err)
	}
	if err := cmd.runTransport(); err != nil {
		t.Fatal(err)
	}
	current := fixtureMaster(t, ctx, h.SSH)
	if current.generation == master.generation || cmd.master != current ||
		!slices.Contains(cmd.Args, current.controlOption()) {
		t.Fatalf("command did not use current generation: %v, %v", cmd.master, cmd.Args)
	}
}

func TestSSHSessionAdmissionOnRelayLinks(t *testing.T) {
	for _, idle := range []time.Duration{0, 5 * time.Second} {
		t.Run(idle.String(), func(t *testing.T) {
			dir := sshRecoveryFixture(t, `
if [ "$host" = relay ]; then
  export HOME="$CX_SSH_FIXTURE/relay-home"
  exec /bin/sh -c "$*"
fi
printf 'ok\n'
`)
			ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
			defer stop()
			exe, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			cx := filepath.Join(dir, "cx")
			if err = os.Symlink(exe, cx); err != nil {
				t.Fatal(err)
			}
			h := endpoint{SSH: "worker", CX: "cx", relay: &endpoint{SSH: "relay", CX: cx}}
			outer := fixtureMaster(t, ctx, "relay")
			t.Setenv("HOME", filepath.Join(dir, "relay-home"))
			inner := fixtureMaster(t, ctx, "worker")
			t.Setenv("HOME", dir)
			outerSlots := reserveSSHTestSlots(t, ctx, outer, sshSessionSlots, false)
			innerSlots := reserveSSHTestSlots(t, ctx, inner, sshSessionSlots, false)

			cmd, err := h.transportCommand(ctx, []string{"version"}, idle)
			if err != nil {
				t.Fatal(err)
			}
			var out, diag bytes.Buffer
			done := make(chan error, 1)
			go func() {
				if idle == 0 {
					cmd.Stdout, cmd.Stderr = &out, &diag
					done <- cmd.runTransport()
				} else {
					done <- cmd.run(ctx, stop, &out, &diag)
				}
			}()
			assertNotStarted := func(host string) {
				t.Helper()
				probe, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
				defer cancel()
				if err := awaitFixtureFile(probe, filepath.Join(dir, host+".paths")); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("%s started despite all slots being occupied: %v", host, err)
				}
			}
			assertNotStarted("relay")
			closeBestEffort(outerSlots[0])
			if err := awaitFixtureFile(ctx, filepath.Join(dir, "relay.paths")); err != nil {
				t.Fatal(err)
			}
			assertNotStarted("worker")

			// The direct controller can use the same target alias while the
			// relay's separate controller is at capacity.
			direct := endpoint{SSH: "worker", CX: "cx"}
			if _, err := direct.runIdle(ctx, io.Discard, "version"); err != nil {
				t.Fatal(err)
			}
			closeBestEffort(innerSlots[0])
			if err := <-done; err != nil || out.String() != "ok\n" {
				t.Fatalf("relay did not progress after release: %q, %v, %s", out.String(), err, diag.String())
			}
		})
	}
}
