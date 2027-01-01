//go:build darwin || linux

package main

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/djylb/timeshim"
)

func TestCanceledSSHEndsItsProxy(t *testing.T) {
	for _, shared := range []bool{false, true} {
		t.Run("shared="+strconv.FormatBool(shared), func(t *testing.T) {
			dir := sshRecoveryFixture(t, `
(exec sleep 60) &
printf '%s\n' "$!" > "$CX_SSH_FIXTURE/proxy.tmp"
mv "$CX_SSH_FIXTURE/proxy.tmp" "$CX_SSH_FIXTURE/proxy"
wait
`)
			t.Setenv("CX_HOME", filepath.Join(dir, "cache"))
			ctx, cancel := fixtureContext(t)
			defer cancel()
			master := fixtureMaster(t, ctx, "worker")
			// The client of an engine query stays longer so that the node can clean up.
			op := "facts"
			if shared {
				op = "rows"
			}
			callCtx, stop := context.WithCancel(ctx)
			defer stop()
			done := make(chan error, 1)
			go func() {
				_, err := (endpoint{name: "w", SSH: "worker", CX: "cx"}).call(callCtx, time.Minute, op)
				done <- err
			}()
			if err := awaitFixtureFile(ctx, filepath.Join(dir, "proxy")); err != nil {
				t.Fatal(err)
			}
			b, err := os.ReadFile(filepath.Join(dir, "proxy"))
			if err != nil {
				t.Fatal(err)
			}
			pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
			if err != nil {
				t.Fatal(err)
			}
			if shared {
				socket := filepath.Join(filepath.Dir(master.state), "cm-x-"+master.generation)
				if err = os.WriteFile(socket, nil, 0600); err != nil {
					t.Fatal(err)
				}
			}
			proxy, err := os.FindProcess(pid)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = proxy.Kill() }()
			stop()
			if err = <-done; err == nil {
				t.Fatal("canceled call succeeded")
			}
			for !shared && processStart(pid) != 0 {
				if ctx.Err() != nil {
					t.Fatal("the proxy outlived its canceled client")
				}
				time.Sleep(10 * time.Millisecond)
			}
			if shared && processStart(pid) == 0 {
				t.Fatal("ended the proxy of a shared connection")
			}
		})
	}
}

func TestSharedRetry(t *testing.T) {
	dir := sshRecoveryFixture(t, `
if [ -f "$CX_SSH_FIXTURE/up" ]; then
  printf 'cx-wire: ready\n' >&2
  printf 'ok\n'
  exit 0
fi
printf 'Connection closed by remote host\n' >&2
exit 255
`)
	t.Setenv("CX_HOME", filepath.Join(dir, "cache"))
	ctx, cancel := fixtureContext(t)
	defer cancel()
	clock := timeshim.NewFake(time.Now())
	ctx = clockContext(ctx, clock)
	fixtureMaster(t, ctx, "worker")
	h := endpoint{name: "w", SSH: "worker", CX: "cx"}
	poll := func() error {
		_, err := h.invokeWithOptions(withSharedRetry(ctx), 5*time.Second, invocationOptions{}, "facts")
		return err
	}
	attempts := func() int {
		b, err := os.ReadFile(filepath.Join(dir, "worker.paths"))
		if err != nil {
			t.Fatal(err)
		}
		return strings.Count(string(b), "\n")
	}
	check := func(step string, want int) {
		t.Helper()
		if got := attempts(); got != want {
			t.Fatalf("%s: %d connections, want %d", step, got, want)
		}
	}
	for range transportRetryFailures {
		if poll() == nil {
			t.Fatal("poll of a dead host succeeded")
		}
	}
	check("first failures", 3)
	if err := poll(); err == nil || !strings.Contains(err.Error(), "next attempt in 5s") {
		t.Fatalf("poll before the next attempt: %v", err)
	}
	check("before the next attempt", 3)
	clock.Advance(transportRetryFirst)
	_ = poll()
	check("next attempt", 4)
	clock.Advance(transportRetryFirst)
	_ = poll()
	check("longer interval", 4)

	// One process tries; the others keep waiting until it has an answer.
	clock.Advance(transportRetryFirst)
	if err := h.awaitSharedRetry(withSharedRetry(ctx), true); err != nil {
		t.Fatal(err)
	}
	if err := h.awaitSharedRetry(withSharedRetry(ctx), true); err != nil {
		t.Fatalf("the process that tries was held back: %v", err)
	}
	claimedRetries.Delete("w")
	if poll() == nil {
		t.Fatal("a second process tried at the same time")
	}
	check("while another process tries", 4)

	// Job controls do not wait, and their answer lets the others through.
	if err := os.WriteFile(filepath.Join(dir, "up"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := h.invokeWithOptions(ctx, 5*time.Second, invocationOptions{}, "facts"); err != nil {
		t.Fatal(err)
	}
	if err := poll(); err != nil {
		t.Fatal(err)
	}
	check("after the host answered", 6)
}
