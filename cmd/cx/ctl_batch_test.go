package main

import (
	"bytes"
	"encoding/json"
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

type batchCLIFixture struct {
	controllerFixture
	src, prompt, batch string
}

func newBatchCLIFixture(t *testing.T) batchCLIFixture {
	t.Helper()
	f := newControllerFixture(t)
	writeCredentialFixture(t, filepath.Join(f.home, ".config", "cx", "hosts.toml"), `
[hosts.target]
ssh = "target"
platform = "linux/amd64"
[hosts.offline]
ssh = "offline"
platform = "linux/amd64"
`, 0600)
	script := filepath.Join(f.home, "batch-ssh.py")
	writeCredentialFixture(t, script, `
import base64, json, os, pathlib, shlex, sys, time
root = pathlib.Path(os.environ["CX_BATCH_FIXTURE"])
host, shell = sys.argv[sys.argv.index("--") + 1:]
command = shlex.split(shell)
if command[-1] in ("wire", "watch-wire"):
    request = json.loads(sys.stdin.readline())
else:
    encoded = command[-1]
    request = json.loads(base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4)))
args = request["Args"]
with (root / "calls").open("a") as log:
    log.write(json.dumps([host, *args]) + "\n")
print("cx-wire: ready", file=sys.stderr, flush=True)
op = args[0]
if op == "facts":
    print("{}")
elif op == "check-profile":
    pass
elif op == "version":
    print("fixture")
elif op == "rows":
    if host == "offline" and not (root / "both-reachable").exists():
        sys.exit(9)
    if host == "target" and (root / "retry-rows").exists():
        (root / "retry-rows").unlink()
        print("Connection reset by peer", file=sys.stderr)
        sys.exit(255)
    rows = []
    if args[1] == "p":
        rows.append({"project": "p", "job": "existing", "status": "running",
                     "module_claims": [{"name": "owned", "paths": ["owned"]}]})
        if (root / "shadow").exists():
            rows.append({"project": "p", "job": "hold", "status": "running",
                         "module_claims": [{"name": "old", "paths": ["old"]}]})
        if host == "target" and (root / "first-registered").exists():
            rows.append({"project": "p", "job": "first", "status": "running", "run_id": "fixture-first",
                         "module_claims": [{"name": "first", "paths": ["first"]}]})
    print(json.dumps(rows))
elif op == "claim-info" and args[1] == "p/quick":
    print(json.dumps({"run_id": "fixture-quick", "status": "done"}))
elif op == "claim-info" and args[1] == "p/first":
    print(json.dumps({"run_id": "fixture-first", "status": "running"}))
elif op in ("snap-receive", "task-receive"):
    if op == "task-receive" and "p/bad-upload" in args:
        sys.exit(9)
    print("done")
elif op == "start-installed-task":
    job = args[1].split("/")[1]
    if job == "hold":
        (root / "holding").touch()
        while not (root / "release").exists():
            time.sleep(0.01)
    if job in ("reject", "uncertain"):
        sys.exit(42 if job == "reject" else 9)
    if host == "target" and job == "first":
        (root / "first-registered").touch()
    print(json.dumps({"run_id": "fixture-" + job}))
else:
    sys.exit(99)
`, 0600)
	writeCredentialFixture(t, filepath.Join(f.home, "ssh"), "#!/bin/sh\nexec "+shellQuote(pythonExe)+" "+shellQuote(script)+" \"$@\"\n", 0700)
	t.Setenv("CX_PUBLISH_RETRY_WINDOW", "0")
	t.Setenv("CX_BATCH_FIXTURE", f.home)
	t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
	fixture := batchCLIFixture{f, filepath.Join(f.home, "src"), filepath.Join(f.home, "prompt"), filepath.Join(f.home, "batch")}
	snapWriteTest(t, filepath.Join(fixture.src, "file"), "fixture")
	snapWriteTest(t, fixture.prompt, "fixture prompt")
	return fixture
}

func (f batchCLIFixture) row(id string, columns ...string) string {
	return strings.Join(append([]string{id, f.prompt}, columns...), "\t")
}

func (f batchCLIFixture) args(extra ...string) []string {
	return append([]string{"run", "target", f.src, "--batch", f.batch, "--json", "--sync", "--profile", "test"}, extra...)
}

func checkBatchOutput(t *testing.T, out []byte, want []string, unchecked ...string) {
	t.Helper()
	var jobs []string
	dec := json.NewDecoder(bytes.NewReader(out))
	for {
		var report struct {
			Job             string
			ClaimsUnchecked []string `json:"claims_unchecked"`
		}
		if err := dec.Decode(&report); errors.Is(err, io.EOF) {
			break
		} else if err != nil || !slices.Equal(report.ClaimsUnchecked, unchecked) {
			t.Fatalf("batch output %s, decode error %v", out, err)
		}
		jobs = append(jobs, report.Job)
	}
	if !slices.Equal(jobs, want) {
		t.Fatalf("jobs = %v, want %v", jobs, want)
	}
}

func TestAgentBuildEnvCLI(t *testing.T) {
	f := newBatchCLIFixture(t)
	snapWriteTest(t, f.batch, f.row("batch-env")+"\n")
	for _, tc := range []struct {
		args []string
		want string
	}{
		{f.args("--env", "GOMAXPROCS=2", "--env", "PATH=secret-value"), agentEnvNames},
		{[]string{"agent", "--continue", "unknown", "--env", "GOMAXPROCS=2", "again"}, "new agent job"},
		{[]string{"run", "unknown", f.src, "bad", f.prompt, "--env", "UV_THREADPOOL_SIZE=1025"}, "between 1 and 1024"},
		{f.args("--env", "GOMAXPROCS=0"), "positive integer"},
	} {
		_, diag := cliStreams(t, 2, nil, f.cx, tc.args...)
		if !strings.Contains(diag, tc.want) || strings.Contains(diag, "secret-value") {
			t.Fatal(diag)
		}
	}
	if _, err := os.Stat(filepath.Join(f.home, "calls")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("preflight contacted node: %v", err)
	}
	for _, tc := range []struct {
		id   string
		args []string
	}{
		{"batch-env", f.args()},
		{"single-env", []string{"run", "target", f.src, "single-env", f.prompt, "--profile", "test", "--sync"}},
	} {
		opts := []string{"--env", "GOMAXPROCS=2", "--env", "UV_THREADPOOL_SIZE=3"}
		cliOutput(t, 0, nil, f.cx, append(tc.args, opts...)...)
		dir, err := submissionDir("target", "p/"+tc.id)
		if err != nil {
			t.Fatal(err)
		}
		var saved queuedJob
		if err := readJSON(filepath.Join(dir, "input.json"), &saved); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(strings.Join(saved.Request.Options, "\x00"), strings.Join(opts, "\x00")) {
			t.Fatalf("saved options = %v", saved.Request.Options)
		}
	}
}

func TestNativeBatchClaimsCLI(t *testing.T) {
	f := newBatchCLIFixture(t)
	accepted := []string{f.row("legacy"), f.row("q/other", `["docs"]`)}
	want := []string{"p/legacy", "q/other"}
	for i := range 22 {
		id := fmt.Sprintf("job-%02d", i)
		accepted = append(accepted, f.row(id, fmt.Sprintf(`["module-%02d"]`, i)))
		want = append(want, "p/"+id)
	}
	rows := append(slices.Clone(accepted), f.row("empty", `[]`), f.row("same", `["ui/sub"]`), f.row("prior", `["owned"]`))
	snapWriteTest(t, f.batch, strings.Join(rows, "\r\n")+"\r\n")
	out, diag := cliStreams(t, 15, nil, f.cx, f.args("--module", "ui")...)
	last := bytes.LastIndexByte(bytes.TrimSuffix(out, []byte{'\n'}), '\n') + 1
	checkBatchOutput(t, out[:last], want, "offline")
	checkBatchOutput(t, out[last:], []string{"p/empty"})
	if !strings.Contains(diag, "target:p/legacy") || !strings.Contains(diag, "target:p/existing") ||
		strings.Count(diag, "facts unavailable or unknown") != 1 || !strings.Contains(diag, "claims_unchecked: offline") {
		t.Fatalf("batch diagnostics = %s", diag)
	}
	calls := make(map[string]int)
	for _, call := range observationCalls(t, f.controllerFixture) {
		switch call[1] {
		case "facts", "check-profile", "rows":
			calls[strings.Join(call, " ")]++
		}
	}
	for _, call := range []string{"target facts --engine codex --profile test", "target check-profile test",
		"target rows p ", "offline rows p ", "target rows q ", "offline rows q "} {
		if calls[call] != 1 {
			t.Fatalf("call count for %q = %d, all calls %v", call, calls[call], calls)
		}
	}
	for _, id := range []string{"p/legacy", "p/empty", "p/job-00"} {
		dir, err := submissionDir("target", id)
		if err != nil {
			t.Fatal(err)
		}
		var saved queuedJob
		if err = readJSON(filepath.Join(dir, "input.json"), &saved); err != nil {
			t.Fatal(err)
		}
		expected := map[string][]string{"p/legacy": {"ui"}, "p/job-00": {"module-00"}}
		if !slices.Equal(saved.Request.Modules, expected[id]) {
			t.Fatalf("%s modules = %v", id, saved.Request.Modules)
		}
	}
	snapWriteTest(t, f.batch, f.row("legacy")+"\n")
	before := len(observationCalls(t, f.controllerFixture))
	out = cliOutput(t, 0, nil, f.cx, f.args("--module", "ui")...)
	checkBatchOutput(t, out, []string{"p/legacy"}, "offline")
	for _, call := range observationCalls(t, f.controllerFixture)[before:] {
		if call[1] == "rows" || call[1] == "start-installed-task" {
			t.Fatalf("idempotent retry observed or dispatched the job again: %v", call)
		}
	}
}

func TestNativeBatchReleasesCompletedWriter(t *testing.T) {
	f := newBatchCLIFixture(t)
	snapWriteTest(t, f.batch, f.row("quick", `["parser"]`)+"\n"+f.row("next", `["parser"]`))
	out := cliOutput(t, 0, nil, f.cx, f.args()...)
	checkBatchOutput(t, out, []string{"p/quick", "p/next"}, "offline")
}

func TestNativeBatchValidatesAllRowsCLI(t *testing.T) {
	f := newBatchCLIFixture(t)
	for _, invalid := range []string{"null", `["ui",null]`, `["ui",2]`, `"ui"`, `["ui"] true`, `[""]`, "[]\textra"} {
		snapWriteTest(t, f.batch, f.row("valid")+"\n"+f.row("invalid", invalid)+"\n")
		_, diag := cliStreams(t, 2, nil, f.cx, f.args("--module", "ui")...)
		if !strings.Contains(diag, "batch line 2") {
			t.Fatalf("invalid %q: %s", invalid, diag)
		}
	}
	if calls := observationCalls(t, f.controllerFixture); len(calls) != 0 {
		t.Fatalf("invalid batch contacted a node: %v", calls)
	}
	dir, err := submissionRoot("target")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("invalid batch touched the submission queue: %v", err)
	}
}

func TestNativeBatchReadOnlyAndRegistrationFailuresCLI(t *testing.T) {
	f := newBatchCLIFixture(t)
	snapWriteTest(t, f.batch, f.row("read-1", `["owned"]`)+"\n"+f.row("read-2", `["owned"]`)+"\n")
	out := cliOutput(t, 0, nil, f.cx, f.args("--sandbox", "read-only")...)
	checkBatchOutput(t, out, []string{"p/read-1", "p/read-2"})
	for _, call := range observationCalls(t, f.controllerFixture) {
		if call[1] == "rows" {
			t.Fatalf("read-only batch observed claims: %v", call)
		}
	}
	rows := []string{f.row("bad-upload", `["net"]`), f.row("network-next", `["net"]`), f.row("reject", `["ui"]`), f.row("replacement", `["ui"]`),
		f.row("uncertain", `["docs"]`), f.row("blocked", `["docs"]`)}
	snapWriteTest(t, f.batch, strings.Join(rows, "\n"))
	out, diag := cliStreams(t, 8, nil, f.cx, f.args()...)
	checkBatchOutput(t, out, []string{"p/network-next", "p/replacement"}, "offline")
	if !strings.Contains(diag, "target:p/uncertain") {
		t.Fatalf("uncertain registration is missing from claims: %s", diag)
	}
}

func TestNativeBatchConcurrentWriterCLI(t *testing.T) {
	f := newBatchCLIFixture(t)
	snapWriteTest(t, filepath.Join(f.home, "shadow"), "")
	snapWriteTest(t, f.batch, f.row("hold", `["first"]`)+"\n"+f.row("conflict", `["late"]`)+"\n")
	release := func() { snapWriteTest(t, filepath.Join(f.home, "release"), "") }
	t.Cleanup(release)
	ctx, cancel := fixtureContext(t)
	defer cancel()
	cmd := exec.CommandContext(ctx, f.cx, f.args()...)
	var out, diag bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &diag
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	for {
		if _, err := os.Stat(filepath.Join(f.home, "holding")); err == nil {
			break
		} else if !os.IsNotExist(err) {
			t.Fatal(err)
		}
		select {
		case err := <-done:
			t.Fatalf("batch exited before pausing: %v\n%s", err, &diag)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	_, conflict := cliStreams(t, 15, nil, f.cx, "run", "target", f.src, "outside-blocked", f.prompt, "--module", "first/sub")
	if !strings.Contains(conflict, "target:p/hold") {
		t.Fatalf("concurrent submission missed the pending batch row: %s", conflict)
	}
	_, conflict = cliStreams(t, 15, nil, f.cx, "run", "target", f.src, "outside-old", f.prompt, "--module", "old")
	if !strings.Contains(conflict, "target:p/hold") {
		t.Fatalf("pending row masked the registered node claim: %s", conflict)
	}
	cliOutput(t, 0, nil, f.cx, "run", "target", f.src, "outside", f.prompt, "--module", "late", "--sync")
	release()
	err := <-done
	exit, ok := errors.AsType[*exec.ExitError](err)
	if !ok || exit.ExitCode() != 15 || !strings.Contains(diag.String(), "target:p/outside") {
		t.Fatalf("batch missed the concurrent registration: %v\n%s", err, &diag)
	}
	checkBatchOutput(t, out.Bytes(), []string{"p/hold"}, "offline")
}

func TestConcurrentBatchesObserveClaims(t *testing.T) {
	f := newBatchCLIFixture(t)
	snapWriteTest(t, filepath.Join(f.home, "both-reachable"), "")
	snapWriteTest(t, filepath.Join(f.home, "retry-rows"), "")
	snapWriteTest(t, f.batch, f.row("first", `["first"]`)+"\n")
	second := filepath.Join(f.home, "second.tsv")
	snapWriteTest(t, second, f.row("second", `["second"]`)+"\n")
	ctx, cancel := fixtureContext(t)
	defer cancel()
	var cmds []*exec.Cmd
	var out, diag [2]bytes.Buffer
	for i, batch := range []string{f.batch, second} {
		cmd := exec.CommandContext(ctx, f.cx, f.args("--batch", batch)...)
		cmd.Stdout, cmd.Stderr = &out[i], &diag[i]
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		cmds = append(cmds, cmd)
	}
	for i, cmd := range cmds {
		if err := cmd.Wait(); err != nil {
			t.Fatalf("batch %d: %v\n%s", i, err, &diag[i])
		}
	}
	checkBatchOutput(t, out[0].Bytes(), []string{"p/first"})
	checkBatchOutput(t, out[1].Bytes(), []string{"p/second"})
	calls := make(map[string]int)
	for _, call := range observationCalls(t, f.controllerFixture) {
		if call[1] == "rows" {
			calls[call[0]]++
		}
	}
	// A batch that starts too long after the other one lists the nodes again.
	if listings := calls["offline"]; listings < 1 || listings > 2 || calls["target"] != listings+1 {
		t.Fatalf("want at most one listing per batch and one target reconnect, got %v", calls)
	}
	_, conflict := cliStreams(t, 15, nil, f.cx, "run", "target", f.src, "blocked", f.prompt, "--module", "first/sub")
	if !strings.Contains(conflict, "target:p/first") {
		t.Fatalf("admission missed the newly registered writer: %s", conflict)
	}
	// Force a fresh listing after the controller receipt has become historical.
	clearClaimObservation(t, "p")
	_, conflict = cliStreams(t, 15, nil, f.cx, "run", "target", f.src, "blocked-fresh", f.prompt, "--module", "first/sub")
	if !strings.Contains(conflict, "target:p/first") {
		t.Fatalf("fresh observation missed the registered writer: %s", conflict)
	}
}

// The clock stands still, so the second submission always starts while the first listing is
// fresh. Without hosts there is no connection that would wait on that clock.
func TestSubmissionsShareClaimObservation(t *testing.T) {
	newControllerFixture(t)
	clock := timeshim.NewFake(time.Now())
	ctx := clockContext(t.Context(), clock)
	for i, want := range []struct {
		advance time.Duration
		reused  bool
	}{{0, false}, {0, true}, {3 * time.Second, false}} {
		clock.Advance(want.advance)
		var scan moduleClaimScan
		if reused, err := scan.sampleForAdmission(ctx, endpoints{}, "p"); err != nil || reused != want.reused {
			t.Fatalf("submission %d: reused %v, error %v; want %+v", i, reused, err, want)
		}
	}
}

func clearClaimObservation(t *testing.T, project string) {
	t.Helper()
	cache, err := controllerCacheRoot()
	if err != nil {
		t.Fatal(err)
	}
	if err = os.Remove(filepath.Join(cache, "submission-claims", project, "observation.json")); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
}

func TestSharedClaimObservationExpiresAndChecksScope(t *testing.T) {
	end := time.Unix(1000, 0)
	clock := timeshim.NewFake(end)
	ctx := clockContext(t.Context(), clock)
	observation := sharedClaimObservation{
		Started: end.Add(-time.Second), Finished: end, Hosts: "nodes", Version: "old",
		Before: map[string]claimObservation{}, Nodes: map[string]claimObservation{},
	}
	if !observation.reusable(ctx, end, "nodes", "old") {
		t.Fatal("a new submitter could not reuse a fresh successful observation")
	}
	if observation.reusable(ctx, end, "nodes", "restarted") || observation.reusable(ctx, end, "other-route", "old") {
		t.Fatal("observation reused across a restarted writer or a different route")
	}
	observation.Failures = map[string]string{"worker": "connection interrupted"}
	if !observation.reusable(ctx, end.Add(-time.Millisecond), "nodes", "old") {
		t.Fatal("concurrent scans should share the failed lookup")
	}
	clock.Advance(time.Millisecond)
	if observation.reusable(ctx, clock.Now(), "nodes", "old") {
		t.Fatal("a new scan should retry the failed lookup")
	}
	observation.Failures = nil
	clock.Advance(2 * time.Second)
	if observation.reusable(ctx, end, "nodes", "old") {
		t.Fatal("an expired observation was reused")
	}
}
