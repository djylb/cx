package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/djylb/timeshim"
)

type controllerFixture struct{ home, cx string }

func TestCommandInputCancelsWindowsStdin(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("Windows console and inherited pipe")
	}
	const child = "CX_TEST_WINDOWS_STDIN"
	if kind := os.Getenv(child); kind != "" {
		if kind == "console" {
			in, e := os.Open("CONIN$")
			if e != nil {
				t.Fatal(e)
			}
			defer closeBestEffort(in)
			os.Stdin = in
		}
		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()
		if _, e := io.ReadAll(commandInput{ctx: ctx}); !errors.Is(e, context.DeadlineExceeded) {
			t.Fatalf("cancel %s stdin: %v", kind, e)
		}
		return
	}
	for _, kind := range []string{"pipe", "console"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := fixtureContext(t)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCommandInputCancelsWindowsStdin$")
			cmd.Env = append(os.Environ(), child+"="+kind)
			if kind == "pipe" {
				r, w, e := os.Pipe()
				if e != nil {
					t.Fatal(e)
				}
				defer closeBestEffort(r)
				defer closeBestEffort(w)
				cmd.Stdin = r
			} else {
				// Give the child a private console without showing a window.
				// SysProcAttr only exposes these fields in Windows builds.
				const createNewConsole = 0x00000010
				cmd.SysProcAttr = new(syscall.SysProcAttr)
				attr := reflect.ValueOf(cmd.SysProcAttr).Elem()
				attr.FieldByName("CreationFlags").SetUint(createNewConsole)
				attr.FieldByName("HideWindow").SetBool(true)
			}
			if out, e := cmd.CombinedOutput(); e != nil {
				t.Fatalf("%s stdin child: %v: %s", kind, e, out)
			}
		})
	}
}

func newControllerFixture(t *testing.T) controllerFixture {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("Unix OpenSSH shell fixture")
	}
	for _, key := range []string{"CX_SESSION", "CLAUDE_CODE_HOST_SESSION_ID", "CLAUDE_CODE_SESSION_ID", "CLAUDE_CODE_CHILD_SESSION", "CODEX_THREAD_ID", "CODEX_SESSION_ID", "OPENCODE_SESSION_ID"} {
		t.Setenv(key, "")
	}
	t.Setenv("CX_SESSION", "fixture")
	dir := t.TempDir()
	exe, e := os.Executable()
	if e != nil {
		t.Fatal(e)
	}
	if e = os.Symlink(exe, filepath.Join(dir, "cx")); e != nil {
		t.Fatal(e)
	}
	state := filepath.Join(dir, "state")
	setTestHost(t, state, nil, "")
	initFixtureState(t, state)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(dir, ".config"))
	for k, v := range map[string]string{"HOME": dir, "CXRUN_STATE": state, "CX_HOME": dir, "CX_PROJECT": "p", "CX_HOSTS": "local", "GORACE": "atexit_sleep_ms=1", "CX_CHAT_LOCAL_ROOT": ""} {
		t.Setenv(k, v)
	}
	for _, engine := range engines {
		if engine.homeEnv != "" {
			t.Setenv(engine.homeEnv, filepath.Join(dir, engine.name+"-account"))
		}
	}
	installFixtureEngines(t, dir)
	joinFixtureWorkers(t, dir)
	return controllerFixture{dir, filepath.Join(dir, "cx")}
}

// installFixtureEngines puts logged-in stand-ins for every engine CLI first on PATH, so
// controller fixtures pass the submission engine check without depending on the host's
// installed engines. Tests that need an engine to run install their own fixture binary.
func installFixtureEngines(t *testing.T, dir string) {
	t.Helper()
	bin := filepath.Join(dir, "fixture-engines")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, e := range engines {
		script := fmt.Sprintf("#!/bin/sh\nif [ \"$1\" = --version ]; then echo fixture; else printf '%%s\\n' %s; fi\n", shellQuote(e.loggedIn))
		if err := os.WriteFile(filepath.Join(bin, e.binary), []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func cliOutput(t *testing.T, code int, stdin []byte, exe string, args ...string) []byte {
	t.Helper()
	stdout, _ := cliStreams(t, code, stdin, exe, args...)
	return stdout
}

func cliStreams(t *testing.T, code int, stdin []byte, exe string, args ...string) ([]byte, string) {
	t.Helper()
	ctx, cancel := fixtureContext(t)
	defer cancel()
	if exe == "python3" {
		exe = pythonExe
	}
	cmd := exec.CommandContext(ctx, exe, args...)
	cmd.Stdin = bytes.NewReader(stdin)
	var diag bytes.Buffer
	cmd.Stderr = &diag
	b, e := cmd.Output()
	actual := 0
	if e != nil {
		var exit *exec.ExitError
		if !errors.As(e, &exit) {
			t.Fatal(e)
		}
		actual = exit.ExitCode()
	}
	if len(args) > 0 && args[0] == "setup" && actual == 0 && diag.Len() != 0 {
		t.Fatalf("unexpected setup stderr: %s", diag.Bytes())
	}
	if actual != code {
		t.Fatalf("%s %v: expected %d, got %d: %s %s", exe, args, code, actual, b, diag.Bytes())
	}
	return b, diag.String()
}
func TestB1CommandContract(t *testing.T) {
	f := newControllerFixture(t)
	a := []string{"exec", "local", "--tag", "sample", "--wait", "--", "/bin/echo", "a ; $x"}
	out := cliOutput(t, 0, nil, f.cx, a...)
	if string(out) != "a ; $x\n" {
		t.Fatalf("literal argv: %q", out)
	}
	cliOutput(t, 0, nil, f.cx, "host", "local", "--set", "slots.test=2")
	for _, tc := range []struct {
		args []string
		obj  bool
	}{
		{[]string{"ls", "--json"}, true}, {[]string{"status", "local:p/sample"}, true}, {[]string{"show", "local:p/sample", "--turn", "1"}, true}, {[]string{"host", "local"}, true},
		{[]string{"tail", "local:p/sample", "--raw"}, false}, {[]string{"tail", "local:p/sample", "--since", "0"}, false}, {[]string{"wait", "local:p/sample", "--timeout", "2m"}, false},
	} {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			got := cliOutput(t, 0, nil, f.cx, tc.args...)
			var a any
			if tc.obj {
				if err := json.Unmarshal(got, &a); err != nil {
					t.Fatalf("Go output %q: %v", got, err)
				}
			}
		})
	}
	// Doctor and overview are fully offline. No real agent login is consulted.
	for _, tool := range []string{"codex", "claude"} {
		if e := os.WriteFile(filepath.Join(f.home, tool), []byte("#!/bin/sh\nexit 1\n"), 0700); e != nil {
			t.Fatal(e)
		}
	}
	t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
	for _, args := range [][]string{{"wait", "--any", "--all-sessions", "--from-start", "--project", "p", "--timeout", "2m"}, {"overview", "--project", "p", "--json"}} {
		got := cliOutput(t, 0, nil, f.cx, args...)
		var a fields
		if err := json.Unmarshal(got, &a); err != nil {
			t.Fatalf("Go output %q: %v", got, err)
		}
		if args[0] == "wait" && (a["job"] != "sample" || a["status"] != "done") {
			t.Fatalf("wait --any: %s", got)
		}
		if args[0] == "overview" && a["local"] == nil {
			t.Fatalf("missing local node: %s", got)
		}
	}
	if b := cliOutput(t, 0, nil, f.cx, a...); len(b) != 0 {
		t.Fatalf("replayed acknowledged exec bytes: %q", b)
	}
	cliOutput(t, 1, nil, f.cx, "exec", "local", "--tag", "sample", "--", "/bin/echo", "changed")
	cliOutput(t, 2, nil, f.cx, "exec", "local", "--tag", "empty")
	cliOutput(t, 17, nil, f.cx, "exec", "local", "--wait", "--tag", "bad", "--", "/bin/sh", "-c", "exit 17")
	cliOutput(t, 17, nil, f.cx, "wait", "local:p/bad")
	cliOutput(t, 124, nil, f.cx, "wait", "--any", "--all-sessions", "--project", "missing", "--timeout", "30ms")
}
func TestB1ReceiveInterruptedMember(t *testing.T) {
	f := newControllerFixture(t)
	path := filepath.Join(f.home, "artifact")
	var wire bytes.Buffer
	z := gzip.NewWriter(&wire)
	if _, e := z.Write([]byte("prefix")); e != nil {
		t.Fatal(e)
	}
	if e := z.Close(); e != nil {
		t.Fatal(e)
	}
	cliOutput(t, 1, wire.Bytes()[:wire.Len()-4], f.cx, "node", "recv", path, "--offset", "0")
	if got := string(cliOutput(t, 0, nil, f.cx, "node", "recv", path, "--offset")); got != "6\n" {
		t.Fatal(got)
	}
	wire.Reset()
	z.Reset(&wire)
	_, _ = z.Write([]byte("suffix"))
	_ = z.Close()
	cliOutput(t, 0, wire.Bytes(), f.cx, "node", "recv", path, "--offset", "6")
	cliOutput(t, 1, wire.Bytes(), f.cx, "node", "recv", path, "--offset", "6")
	b, e := os.ReadFile(path)
	if e != nil || string(b) != "prefixsuffix" {
		t.Fatal(string(b), e)
	}
}
func TestB1RelaySetup(t *testing.T) {
	f := newControllerFixture(t)
	dir := filepath.Join(f.home, ".config", "cx")
	if e := os.MkdirAll(dir, 0700); e != nil {
		t.Fatal(e)
	}
	// Each alias has a separate home and cwd. The mock accepts only system SSH's
	// batch/timeout options, checks the jump alias, and never opens a socket.
	for _, name := range []string{"first", "second"} {
		p := filepath.Join(f.home, name)
		if e := os.MkdirAll(p, 0700); e != nil {
			t.Fatal(e)
		}
		if e := os.Symlink(f.cx, filepath.Join(p, "cx")); e != nil {
			t.Fatal(e)
		}
	}
	cfg := fmt.Sprintf("[hosts.first]\nssh='first'\ncx='%s'\n[hosts.second]\nssh='second'\ncx='%s'\nvia='first'\n", filepath.Join(f.home, "first", "cx"), filepath.Join(f.home, "second", "cx"))
	if e := os.WriteFile(filepath.Join(dir, "hosts.toml"), []byte(cfg), 0600); e != nil {
		t.Fatal(e)
	}
	script := "#!/bin/sh\nset -eu\ntest \"$1\" = -oBatchMode=yes && test \"$2\" = -oCompression=yes && test \"$3\" = -oConnectTimeout=90\ntest \"$4\" = -oControlMaster=auto && test \"$6\" = -oControlPersist=10m\nshift 6\nif test \"$1\" = -J; then test \"$2\" = first; shift 2; fi\n# cx passes \"--\" before the alias; rsync -e invocations do not.\nif test \"$1\" = --; then shift; fi\ncase \"$1\" in first|second);; *) exit 99;; esac\nif test \"$1\" = second; then test \"$PWD\" = \"$CX_FIXTURE/first\" || exit 98; fi\ncd \"$CX_FIXTURE/$1\"\nexport HOME=\"$PWD\" CXRUN_STATE=\"$PWD/state\"\nshift\n# Like ssh, join the remaining operands into one remote command line.\nexec /bin/sh -c \"$*\"\n"
	if e := os.WriteFile(filepath.Join(f.home, "ssh"), []byte(script), 0700); e != nil {
		t.Fatal(e)
	}
	t.Setenv("CX_FIXTURE", f.home)
	t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
	sftp := `#!/usr/bin/env python3
import os, sys, shlex, shutil
alias=sys.argv[-1]
assert alias == "second" and os.path.samefile(os.getcwd(),os.path.join(os.environ["CX_FIXTURE"], "first"))
os.chdir(os.path.join(os.environ["CX_FIXTURE"], alias))
for line in sys.stdin:
    op, *args=shlex.split(line)
    if op=="put": shutil.copyfile(*args)
    elif op=="chmod": os.chmod(args[1],int(args[0],8))
    elif op=="rm": os.remove(args[0])
    else: sys.exit(3)
`
	if e := os.WriteFile(filepath.Join(f.home, "sftp"), []byte(sftp), 0700); e != nil {
		t.Fatal(e)
	}
	dest := filepath.Join(f.home, "second", "cx")
	if e := os.Remove(dest); e != nil {
		t.Fatal(e)
	}
	for _, tool := range []string{"claude", "codex"} {
		if e := os.WriteFile(filepath.Join(f.home, tool), []byte("#!/bin/sh\nexit 1\n"), 0700); e != nil {
			t.Fatal(e)
		}
	}
	diag := cliOutput(t, 0, nil, f.cx, "doctor", "second", "--json")
	var report map[string]fields
	if e := json.Unmarshal(diag, &report); e != nil || report["second"]["node_available"] != false {
		t.Fatal(string(diag), e)
	}
	if _, e := os.Stat(dest); !os.IsNotExist(e) {
		t.Fatal("doctor installed cx")
	}
	if out := cliOutput(t, 0, nil, f.cx, "exec", "second", "--wait", "--timeout", "5s", "--", "/bin/echo", "cold relay"); string(out) != "cold relay\n" {
		t.Fatalf("first command through relay: %q", out)
	}
	cliOutput(t, 0, nil, f.cx, "setup", "second")
	cfgBytes, e := os.ReadFile(filepath.Join(dir, "hosts.toml"))
	if e != nil || !strings.Contains(string(cfgBytes), runtime.GOOS+"/"+runtime.GOARCH) {
		t.Fatal(string(cfgBytes), e)
	}
	before, e := os.Stat(dest)
	if e != nil {
		t.Fatal(e)
	}
	cliOutput(t, 0, nil, f.cx, "host", "second", "--set", "slots.test=4")
	cliOutput(t, 0, nil, f.cx, "setup", "second")
	after, e := os.Stat(dest)
	if e != nil || !os.SameFile(before, after) {
		t.Fatal("unchanged version replaced", e)
	}
	out := cliOutput(t, 0, nil, f.cx, "host", "second")
	if !bytes.Contains(out, []byte(`"test":4`)) {
		t.Fatal(string(out))
	}
	cache, e := filepath.Glob(filepath.Join(f.home, "first", ".cache", "cx", "bin", "*", "*", "cx"))
	if e != nil || len(cache) != 1 {
		t.Fatal(cache, e)
	}
}

type fixtureDownload func(*http.Request) (*http.Response, error)

func (fn fixtureDownload) RoundTrip(r *http.Request) (*http.Response, error) { return fn(r) }
func TestB1ReleaseFallback(t *testing.T) {
	f := newControllerFixture(t)
	t.Setenv("PATH", f.home)
	t.Setenv("CX_SETUP_BINARY", "")
	version := strings.Repeat("b", 64)
	plat := "linux/arm64"
	if runtime.GOOS+"/"+runtime.GOARCH == plat {
		plat = "windows/amd64"
	}
	ctx, cancel := fixtureContext(t)
	defer cancel()
	if _, e := cacheArtifact(ctx, version, plat, releaseSource{}); e == nil {
		t.Fatal("missing release config accepted")
	}
	requests := 0
	old := http.DefaultClient
	defer func() { http.DefaultClient = old }()
	http.DefaultClient = &http.Client{Transport: fixtureDownload(func(r *http.Request) (*http.Response, error) {
		requests++
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("release"))}, nil
	})}
	key := strings.ReplaceAll(plat, "/", "-")
	release := releaseSource{URL: "fixture:/{platform}/{version}", SHA256: map[string]string{key: strings.Repeat("0", 64)}}
	if _, e := cacheArtifact(ctx, version, plat, release); e == nil {
		t.Fatal("bad digest accepted")
	}
	path, _ := cachePath(version, plat)
	if _, e := os.Stat(path); !os.IsNotExist(e) {
		t.Fatal("failed release published", e)
	}
	release.SHA256[key] = fmt.Sprintf("%x", sha256.Sum256([]byte("release")))
	for range 2 {
		if _, e := cacheArtifact(ctx, version, plat, release); e != nil {
			t.Fatal(e)
		}
	}
	if requests != 2 {
		t.Fatal("cache miss", requests)
	}
}

func TestWatchWireCancellation(t *testing.T) {
	f := newControllerFixture(t)
	// A local SSH stand-in acknowledges both the request and the cancellation EOF.
	mock := `#!/bin/sh
IFS= read -r request || exit 1
echo ready
cat >/dev/null
echo closed
`
	if err := os.WriteFile(filepath.Join(f.home, "ssh"), []byte(mock), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
	ctx, cancel := fixtureContext(t)
	defer cancel()
	h := endpoint{SSH: "fixture", CX: "cx"}
	cmd, err := h.transportCommand(ctx, []string{"wait-poll"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.startTransport(); err != nil {
		t.Fatal(err)
	}
	r := bufio.NewReader(stdout)
	ready, readErr := r.ReadString('\n')
	cancel()
	ack, ackErr := io.ReadAll(r)
	waitErr := cmd.waitTransport()
	if readErr != nil || ready != "ready\n" || ackErr != nil || string(ack) != "closed\n" {
		t.Fatalf("watch-wire handshake: %q (%v), cancellation: %q (%v), wait: %v", ready, readErr, ack, ackErr, waitErr)
	}
	if waitErr != nil && !errors.Is(waitErr, context.Canceled) {
		t.Fatal(waitErr)
	}
}

func TestB1ConnectionAndProgressClocks(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell clock fixture")
	}
	for _, scenario := range []string{"handshake", "progress", "silence"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, cancel := fixtureContext(t)
			defer cancel()
			clock := timeshim.NewFake(time.Now())
			ctx = clockContext(ctx, clock)
			processCtx, stop := context.WithCancel(ctx)
			defer stop()
			reader, writer, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer closeBestEffort(reader)
			defer closeBestEffort(writer)
			cmd := exec.CommandContext(processCtx, "/bin/sh", "-c", `
echo proxy-banner >&2
IFS= read -r start || exit 2
printf 'cx-wire: ready\n' >&2
IFS= read -r next || exit 2
echo progress
IFS= read -r finish || exit 2
`)
			cmd.Stdin = reader
			done := make(chan error, 1)
			const connect, idle = time.Minute, time.Second
			go func() {
				_, runErr := runWithActivity(ctx, &transportProcess{Cmd: cmd, ctx: processCtx}, stop, connect, idle, io.Discard, io.Discard, nil, false)
				done <- runErr
			}()
			waitFor := func(d time.Duration) {
				t.Helper()
				if waitErr := clock.WaitDeadline(ctx, clock.Now().Add(d)); waitErr != nil {
					t.Fatal(waitErr)
				}
			}
			write := func(text string) {
				t.Helper()
				if _, writeErr := io.WriteString(writer, text+"\n"); writeErr != nil {
					t.Fatal(writeErr)
				}
			}
			waitFor(connect)
			if scenario == "handshake" {
				clock.Advance(2 * idle)
			}
			write("start")
			waitFor(idle)
			if scenario == "silence" {
				clock.AdvanceToNext()
			} else {
				clock.Advance(idle / 2)
				write("next")
				waitFor(idle)
				clock.Advance(idle / 2)
				write("finish")
			}
			err = <-done
			if scenario == "silence" {
				if !errors.Is(err, errWireSilence) || !strings.Contains(err.Error(), "waiting for node response") {
					t.Fatal(err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
		})
	}
	for _, tc := range []struct {
		platform, diag string
		fallback       bool
	}{{"windows", "Bad configuration option: ControlMaster", true}, {"windows", "Host key verification failed", false}, {"linux", "Bad configuration option: ControlMaster", false}} {
		if unsupportedDiagnostic(tc.platform, tc.diag) != tc.fallback {
			t.Fatal(tc)
		}
	}
}

func TestWaitRPCDeadlineAfterRelayHandshake(t *testing.T) {
	f := newControllerFixture(t)
	t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
	// The upstream link is healthy. EOF on watch-wire stdin cancels the relay
	// before the downstream node has acknowledged the call.
	script := "#!/bin/sh\nprintf 'cx-wire: hop-ready\\n' >&2\ncat >/dev/null\n"
	if err := os.WriteFile(filepath.Join(f.home, "ssh"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := fixtureContext(t)
	defer cancel()
	start := time.Now()
	clock := timeshim.NewFake(start)
	ctx, stop := timeshim.WithTimeout(clockContext(ctx, clock), clock, time.Second)
	defer stop()
	done := make(chan error, 1)
	go func() {
		_, err := waitRPC(ctx, endpoint{SSH: "fixture", CX: f.cx}, time.Second, time.Second+waitTransportGrace, "wait-poll", waitPollRequest{})
		done <- err
	}()
	if err := clock.WaitDeadline(ctx, start.Add(3*time.Second)); err != nil {
		t.Fatal(err)
	}
	// The request deadline fires while the relay's three-second wire timer is armed.
	clock.Advance(time.Second)
	err := <-done
	if err == nil || !strings.Contains(err.Error(), "relay ready, waiting for node") {
		t.Fatalf("lost the transport phase: %v", err)
	}
}

func TestWaitJobRPCLeavesTransportTimeInShortPoll(t *testing.T) {
	f := newControllerFixture(t)
	t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
	script := "#!/bin/sh\nIFS= read -r request\nprintf '%s\\n' \"$request\"\n"
	if err := os.WriteFile(filepath.Join(f.home, "ssh"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := fixtureContext(t)
	defer cancel()
	clock := timeshim.NewFake(time.Now())
	bounded, stop := timeshim.WithTimeout(clockContext(ctx, clock), clock, 14*time.Second)
	defer stop()
	r, err := waitJobRPC(bounded, endpoint{SSH: "fixture", CX: f.cx}, waitPollRequest{Limit: waitPollInterval})
	if err != nil {
		t.Fatalf("wait-poll failed: %v", err)
	}
	if r.code != 0 {
		t.Fatalf("wait-poll exit %d", r.code)
	}
	var frame invocation
	if err = json.Unmarshal(r.data, &frame); err != nil || len(frame.Args) != 2 {
		t.Fatalf("invalid wait-poll invocation %s: %v", r.data, err)
	}
	var req waitPollRequest
	if err = json.Unmarshal([]byte(frame.Args[1]), &req); err != nil || req.Limit != 2*time.Second {
		t.Fatalf("short node poll = %s, want 2s of the 8s attempt budget: %v", req.Limit, err)
	}
}

func TestB1RawCursorAndFullJSON(t *testing.T) {
	f := newControllerFixture(t)
	payload := strings.Repeat("字", 400) + "$x"
	cliOutput(t, 0, nil, f.cx, "exec", "local", "--tag", "large", "--wait", "--", "/bin/echo", payload)
	for i, want := range []string{payload + "\n", ""} {
		got := cliOutput(t, 0, nil, f.cx, "tail", "local:p/large", "--raw", "--cursor", "consumer")
		if string(got) != want {
			t.Fatalf("cursor pass %d: %d bytes", i, len(got))
		}
	}
	for _, tc := range []struct {
		args []string
		full bool
	}{{[]string{"show", "local:p/large", "--json", "--max-bytes", "1"}, true}, {[]string{"show", "local:p/large"}, false}} {
		b := cliOutput(t, 0, nil, f.cx, tc.args...)
		var obj struct{ Report string }
		if e := json.Unmarshal(b, &obj); e != nil {
			t.Fatal(e)
		}
		if (obj.Report == payload+"\n") != tc.full {
			t.Fatal("incorrect report preview")
		}
	}
}

func TestB1HostsEmitCompletedQueries(t *testing.T) {
	f := newControllerFixture(t)
	config := filepath.Join(f.home, ".config", "cx")
	if err := os.MkdirAll(config, 0700); err != nil {
		t.Fatal(err)
	}
	hosts := "[hosts.slow]\nssh='slow'\n[hosts.fast]\nssh='fast'\n[hosts.failed]\nssh='failed'\n"
	if err := os.WriteFile(filepath.Join(config, "hosts.toml"), []byte(hosts), 0600); err != nil {
		t.Fatal(err)
	}
	release := filepath.Join(f.home, "release-slow")
	script := `#!/bin/sh
set -eu
while test "$1" != --; do shift; done
case "$2" in
slow)
  i=0
  while test "$i" -lt 300; do
    if test -f "$CX_HOSTS_FIXTURE_RELEASE"; then
      printf '{"cpu_cores":1}\n'
      exit 0
    fi
    i=$((i+1))
    sleep .02
  done
  exit 99
  ;;
fast) printf '{"cpu_cores":2}\n' ;;
failed) printf '{"raw":"unattributed node output"}\n'; exit 7 ;;
*) exit 98 ;;
esac
`
	if err := os.WriteFile(filepath.Join(f.home, "ssh"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("CX_HOSTS", "slow,fast,failed")
	t.Setenv("CX_HOSTS_FIXTURE_RELEASE", release)

	ctx, cancel := fixtureContext(t)
	defer cancel()
	cmd := exec.CommandContext(ctx, f.cx, "hosts", "--json")
	cmd.WaitDelay = time.Second
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cmd.ProcessState == nil {
			_ = os.WriteFile(release, nil, 0600)
			cancel()
			_ = cmd.Wait()
		}
	}()
	lines := bufio.NewScanner(stdout)
	read := func() fields {
		t.Helper()
		if !lines.Scan() {
			t.Fatalf("missing host row: %v, %v", lines.Err(), ctx.Err())
		}
		var row fields
		if err := json.Unmarshal(lines.Bytes(), &row); err != nil {
			t.Fatalf("invalid host row %q: %v", lines.Text(), err)
		}
		return row
	}
	first := map[string]fields{}
	for range 2 {
		row := read()
		host, _ := row["host"].(string)
		first[host] = row
	}
	if first["fast"]["cpu_cores"] != float64(2) || first["failed"]["error"] != "exit 7" || len(first["failed"]) != 2 {
		t.Fatalf("unexpected rows before releasing the slow host: %v", first)
	}
	if err := os.WriteFile(release, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if slow := read(); slow["host"] != "slow" || slow["cpu_cores"] != float64(1) {
		t.Fatalf("unexpected slow host row: %v", slow)
	}
	if lines.Scan() || lines.Err() != nil {
		t.Fatalf("unexpected extra output %q: %v", lines.Text(), lines.Err())
	}
	if err := cmd.Wait(); cmd.ProcessState.ExitCode() != 7 {
		t.Fatalf("hosts exit code: %v", err)
	}
}

func TestTailMissingRegistration(t *testing.T) {
	f := newControllerFixture(t)
	for _, mode := range []string{"--from-start", "--raw", "--messages"} {
		_, diag := cliStreams(t, 11, nil, f.cx, "tail", "local:p/missing", mode, "--timeout", "5s")
		if !strings.Contains(diag, "local:p/missing not registered") || strings.Contains(diag, "file does not exist") {
			t.Fatalf("%s: %s", mode, diag)
		}
	}
}

func TestTailCommandJobShowsOutput(t *testing.T) {
	f := newControllerFixture(t)
	cliOutput(t, 0, nil, f.cx, "exec", "local", "--tag", "echo", "--wait", "--", "/bin/echo", "command output")
	if got := string(cliOutput(t, 0, nil, f.cx, "tail", "local:p/echo")); got != "command output\n" {
		t.Fatalf("tail = %q", got)
	}
}

func TestFinishedJobRemovesScratchDirectory(t *testing.T) {
	f := newControllerFixture(t)
	cliOutput(t, 0, nil, f.cx, "exec", "local", "--tag", "scratch", "--wait", "--", "/bin/sh", "-c", `echo data > "$TMPDIR/left"`)
	dir, err := jobDir(os.Getenv("CXRUN_STATE"), "p/scratch")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := fixtureContext(t)
	defer cancel()
	// The runner removes it after publishing the final state, just before it exits.
	if err = awaitRemovedFixtureFile(ctx, filepath.Join(dir, jobTempDir)); err != nil {
		t.Fatal(err)
	}
}

func TestActiveRowsSkipFinishedJobs(t *testing.T) {
	f := newControllerFixture(t)
	cliOutput(t, 0, nil, f.cx, "exec", "local", "--tag", "finished", "--wait", "--", "/bin/echo", "done")
	if all := cliOutput(t, 0, nil, f.cx, "node", "rows", "", ""); !bytes.Contains(all, []byte(`"finished"`)) {
		t.Fatalf("full rows miss the finished job: %s", all)
	}
	if active := cliOutput(t, 0, nil, f.cx, "node", "active-rows"); string(bytes.TrimSpace(active)) != "[]" {
		t.Fatalf("active rows = %s", active)
	}
}

func TestReportWireProgress(t *testing.T) {
	r, w := io.Pipe()
	stop := reportWireProgress(w, time.Millisecond)
	buf := make([]byte, 2*len(wireProgress))
	if _, err := io.ReadFull(r, buf); err != nil || string(buf) != wireProgress+wireProgress {
		t.Fatalf("progress = %q, %v", buf, err)
	}
	stop()
	_ = r.Close()
	if diag := cleanDiag(append(buf, "node error\n"...)); diag != "node error\n" {
		t.Fatalf("progress leaks into diagnostics: %q", diag)
	}
}
