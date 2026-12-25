package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/djylb/timeshim"
)

const missingPreflightSnapshot = "0000000000000000000000000000000000000000000000000000000000000000"

func seedEngineFacts(t *testing.T, hs endpoints, host, engine, path, login string, asOf time.Time) {
	t.Helper()
	var installed any
	if path != "" {
		installed = path
	}
	data, err := json.Marshal(fields{"default_profile": "",
		"engines": fields{engine: fields{"path": installed, "login_status": stringOrNil(login)}}})
	if err != nil {
		t.Fatal(err)
	}
	saveHostFacts(t.Context(), hs[host], host, data, asOf)
}

func seedModelCatalogue(t *testing.T, hs endpoints, host, profile, mode, engine string, models []modelInfo, asOf time.Time) {
	t.Helper()
	saveHostModels(t.Context(), hs[host], host, hostModels{Profile: profile, ConfigMode: mode,
		Engines: map[string]engineModels{engine: {Status: "available", Models: models}}}, asOf)
}

// A disposable SSH node only serves observation calls. Dispatch is always an
// error, so no test can accidentally start an engine or upload a snapshot.
func engineObservationFixture(t *testing.T, facts string) (controllerFixture, endpoints, string) {
	t.Helper()
	f := newControllerFixture(t)
	writeCredentialFixture(t, filepath.Join(f.home, ".config", "cx", "hosts.toml"), `
[hosts.target]
ssh = "fixture-target"
platform = "linux/amd64"
[hosts.ready]
ssh = "never-probe-ready"
platform = "linux/amd64"
`, 0600)
	body := filepath.Join(f.home, "facts.json")
	writeCredentialFixture(t, body, facts, 0600)
	script := filepath.Join(f.home, "observe.py")
	writeCredentialFixture(t, script, `
import json, os, sys, time
root = os.environ["CX_OBSERVATION_FIXTURE"]
request = json.loads(sys.stdin.readline())
args = request["Args"]
with open(os.path.join(root, "calls"), "a") as f:
    f.write(json.dumps(args) + "\n")
print("cx-wire: ready", file=sys.stderr, flush=True)
if os.path.exists(os.path.join(root, "fail")):
    sys.exit(9)
if args[0] == "facts":
    if os.path.exists(os.path.join(root, "block-facts")):
        open(os.path.join(root, "facts-started"), "w").close()
        while not os.path.exists(os.path.join(root, "release-facts")):
            time.sleep(0.01)
    print(open(os.path.join(root, "facts.json")).read(), flush=True)
elif args[0] == "claim-info":
    print(open(os.path.join(root, "claim.json")).read(), flush=True)
else:
    sys.exit(42)
`, 0600)
	writeCredentialFixture(t, filepath.Join(f.home, "ssh"), "#!/bin/sh\nexec "+shellQuote(pythonExe)+" "+shellQuote(script)+"\n", 0700)
	t.Setenv("CX_OBSERVATION_FIXTURE", f.home)
	t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
	hs, err := loadEndpoints()
	if err != nil {
		t.Fatal(err)
	}
	return f, hs, body
}

func observationCalls(t *testing.T, f controllerFixture) [][]string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(f.home, "calls"))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	var calls [][]string
	for _, line := range bytes.Split(bytes.TrimSpace(b), []byte("\n")) {
		var args []string
		if err = json.Unmarshal(line, &args); err != nil {
			t.Fatal(err)
		}
		calls = append(calls, args)
	}
	return calls
}

func TestNodeEngineFactsNormalizeOnlyPath(t *testing.T) {
	for _, tc := range []struct{ wire, want string }{
		{`{"installed":true,"login_required":true,"login_status":"logged_in"}`, "unknown"},
		{`{"path":null,"installed":true}`, "not_installed"},
		{`{"path":"/fixture/codex","installed":false,"login_status":"logged_out"}`, "logged_out"},
	} {
		var wire nodeEngineFact
		if err := json.Unmarshal([]byte(tc.wire), &wire); err != nil {
			t.Fatal(err)
		}
		fact := wire.normalized()
		if got := fact.state(); got != tc.want {
			t.Errorf("%s: got %s, want %s", tc.wire, got, tc.want)
		}
	}
}

func TestSubmissionEnginePreflightCLI(t *testing.T) {
	f, hs, _ := engineObservationFixture(t, `{"default_profile":"","engines":{"opencode":{"path":null,"login_status":null}}}`)
	now := observationTime(t.Context())
	seedEngineFacts(t, hs, "target", "opencode", "", "", now)
	seedEngineFacts(t, hs, "ready", "opencode", "/fixture/opencode", "logged_in", now)
	seedModelCatalogue(t, hs, "ready", "", "global", "opencode", []modelInfo{{ID: "fixture/model"}}, now)
	prompt := filepath.Join(f.home, "prompt")
	writeCredentialFixture(t, prompt, "fixture", 0600)
	for _, args := range [][]string{
		{"run", "target", f.home, "blocked", prompt, "--engine", "opencode", "--model", "fixture/model", "--snapshot", missingPreflightSnapshot},
		{"submit", "target", f.home, "blocked", prompt, "--engine", "opencode", "--model", "fixture/model", "--snapshot", missingPreflightSnapshot},
		{"agent", "--host", "target", "--dir", f.home, "--engine", "opencode", "--model", "fixture/model", "--snapshot", missingPreflightSnapshot, "fixture"},
	} {
		out, diag := cliStreams(t, 2, nil, f.cx, args...)
		if len(out) != 0 || !strings.Contains(diag, "engine opencode is not_installed") || !strings.Contains(diag, ": ready") {
			t.Fatalf("%v: %s %s", args, out, diag)
		}
	}
	if calls := observationCalls(t, f); len(calls) != 3 {
		t.Fatalf("denials must each recheck only the target: %v", calls)
	}
	root, err := submissionRoot("target")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(root); !os.IsNotExist(err) {
		t.Fatalf("preflight registered a job: %v", err)
	}
}

func TestSubmissionNegativeCacheRechecked(t *testing.T) {
	for _, old := range []string{"not_installed", "logged_out"} {
		t.Run(old, func(t *testing.T) {
			f, hs, _ := engineObservationFixture(t, `{"default_profile":"","engines":{"claude":{"path":"/fixture/claude","login_status":"logged_in"}}}`)
			path := "/fixture/claude"
			if old == "not_installed" {
				path = ""
			}
			seedEngineFacts(t, hs, "target", "claude", path, "logged_out", observationTime(t.Context()))
			err := checkSubmissionEngine(t.Context(), hs, hs["target"], "target", "claude", "", "", "", defaultSandbox, true)
			if err != nil || len(observationCalls(t, f)) != 1 {
				t.Fatalf("fresh login/installation not accepted: %v", err)
			}
		})
	}
}

func TestSubmissionLocalValidationBeforeProbe(t *testing.T) {
	f, _, _ := engineObservationFixture(t, `{}`)
	prompt := filepath.Join(f.home, "prompt")
	writeCredentialFixture(t, prompt, "fixture", 0600)
	_, diag := cliStreams(t, 2, nil, f.cx, "run", "target", f.home, "invalid", prompt, "--engine", "opencode", "--model", "badformat")
	if !strings.Contains(diag, "PROVIDER/MODEL") || len(observationCalls(t, f)) != 0 {
		t.Fatalf("local argument error contacted the node: %s", diag)
	}
}

func TestSubmissionModelPreflightCLI(t *testing.T) {
	f := newControllerFixture(t)
	hs, err := loadEndpoints()
	if err != nil {
		t.Fatal(err)
	}
	now := observationTime(t.Context())
	seedEngineFacts(t, hs, "local", "codex", "/fixture/codex", "logged_in", now)
	seedModelCatalogue(t, hs, "local", "", "global", "codex",
		[]modelInfo{{ID: "fixture-model", Efforts: []string{"fixture-effort"}}, {ID: "unknown-efforts"}, {ID: "gpt-6.2-sol"}}, now)
	prompt := filepath.Join(f.home, "prompt")
	writeCredentialFixture(t, prompt, "fixture", 0600)
	for _, tc := range []struct{ model, effort, notice string }{
		{"missing", "", "not in the cached model list"},
		{"sol", "", `Matching full IDs are "gpt-6.2-sol"`},
		{"gpt-6.2-sol", "", ""},
		{"fixture-model", "bad-effort", "does not support effort"},
		{"fixture-model", "fixture-effort", ""},
		{"unknown-efforts", "any-effort", ""},
		{"", "any-effort", ""},
	} {
		args := []string{"run", "local", f.home, "blocked", prompt, "--snapshot", missingPreflightSnapshot, "--model", tc.model, "--effort", tc.effort}
		_, diag := cliStreams(t, 2, nil, f.cx, args...)
		if !strings.Contains(diag, "no such file") ||
			strings.Contains(diag, "cx: notice:") != (tc.notice != "") ||
			tc.notice != "" && !strings.Contains(diag, tc.notice) {
			t.Fatalf("%v: %s", tc, diag)
		}
	}
}

func TestBatchModelPreflightSuggestsFullIDOnce(t *testing.T) {
	f := newBatchCLIFixture(t)
	hs, err := loadEndpoints()
	if err != nil {
		t.Fatal(err)
	}
	hidden := true
	seedModelCatalogue(t, hs, "target", "test", "global", "codex", []modelInfo{
		{ID: "gpt-6.3-sol", Hidden: &hidden}, {ID: "gpt-6.2-sol"}, {ID: "gpt-6.1-sol"}, {ID: "gpt-6.2-astra"},
	}, observationTime(t.Context()))
	snapWriteTest(t, f.batch, f.row("model-first")+"\n"+f.row("model-second")+"\n")
	out, diag := cliStreams(t, 0, nil, f.cx, f.args("--model", "sol")...)
	checkBatchOutput(t, out, []string{"p/model-first", "p/model-second"})
	if strings.Count(diag, `Matching full IDs are "gpt-6.2-sol", "gpt-6.1-sol"`) != 1 ||
		strings.Contains(diag, "gpt-6.3-sol") || !strings.Contains(diag, "cx models target --engine codex --profile test") {
		t.Fatalf("batch model notice: %s", diag)
	}
	for _, job := range []string{"p/model-first", "p/model-second"} {
		dir, pathErr := submissionDir("target", job)
		if pathErr != nil {
			t.Fatal(pathErr)
		}
		var saved queuedJob
		if readErr := readJSON(filepath.Join(dir, "input.json"), &saved); readErr != nil {
			t.Fatal(readErr)
		}
		args := saved.Request.Options
		at := slices.Index(args, "--model")
		if at < 0 || at+1 >= len(args) || args[at+1] != "sol" {
			t.Fatalf("%s model changed before registration: %v", job, args)
		}
	}
	for _, call := range observationCalls(t, f.controllerFixture) {
		if call[1] == "models" {
			t.Fatalf("batch started an extra model query: %v", call)
		}
	}
}

func TestSubmissionUnknownProbeBackoff(t *testing.T) {
	for _, seedNegative := range []bool{false, true} {
		t.Run(fmt.Sprint(seedNegative), func(t *testing.T) {
			f, hs, _ := engineObservationFixture(t, `{}`)
			writeCredentialFixture(t, filepath.Join(f.home, "fail"), "", 0600)
			clock := timeshim.NewFake(time.Now().UTC())
			ctx := clockContext(t.Context(), clock)
			if seedNegative {
				seedEngineFacts(t, hs, "target", "codex", "", "", clock.Now())
			}
			for range 2 {
				if err := checkSubmissionEngine(ctx, hs, hs["target"], "target", "codex", "", "", "", defaultSandbox, true); err != nil {
					t.Fatal(err)
				}
			}
			if calls := observationCalls(t, f); len(calls) != 1 {
				t.Fatalf("unknown observations were not briefly cached: %v", calls)
			}
			clock.Advance(unknownFactsTTL + time.Second)
			if err := checkSubmissionEngine(ctx, hs, hs["target"], "target", "codex", "", "", "", defaultSandbox, true); err != nil {
				t.Fatal(err)
			}
			if calls := observationCalls(t, f); len(calls) != 2 {
				t.Fatalf("unknown backoff did not expire on context clock: %v", calls)
			}
		})
	}
}

func TestHostObservationsProfilesAndExpiry(t *testing.T) {
	t.Setenv("CX_HOME", t.TempDir())
	h := endpoint{State: "/fixture/state"}
	hs := endpoints{"target": h}
	clock := timeshim.NewFake(time.Now().UTC())
	ctx := clockContext(t.Context(), clock)
	now := observationTime(ctx)
	saveHostFacts(ctx, h, "target", []byte(`{"default_profile":"selected","engines":{"codex":{"path":"/private/base","login_status":"logged_in"}},"profiles":{"selected":{"engines":{"codex":{"path":"/private/selected","login_status":"logged_in"}}}}}`), now)
	seedModelCatalogue(t, hs, "target", "", "global", "codex", []modelInfo{{ID: "base"}}, now)
	seedModelCatalogue(t, hs, "target", "selected", "isolated", "codex", []modelInfo{{ID: "profile"}}, now)
	seedModelCatalogue(t, hs, "target", "selected", "global", "codex", []modelInfo{{ID: "global"}}, now)
	selected, err := submissionFacts(ctx, h, "target", "codex", "", true, false)
	if err != nil || !selected.Cached || !selected.AccountKnown || selected.Profile != "selected" || selected.Fact.state() != "logged_in" {
		t.Fatalf("default profile fact: %+v (%v)", selected, err)
	}
	for _, tc := range []struct {
		model, sandbox string
		notice         bool
	}{
		{"profile", "read-only", false}, {"base", "read-only", true},
		{"global", dangerFullAccess, false}, {"profile", dangerFullAccess, true},
	} {
		mode := modelConfigMode(tc.sandbox)
		if notice := cachedModelNotice(ctx, h, "target", "codex", "selected", mode, tc.model, ""); (notice != "") != tc.notice {
			t.Fatalf("%+v: %s", tc, notice)
		}
	}
	clock.Advance(modelsTTL + time.Second)
	if notice := cachedModelNotice(ctx, h, "target", "codex", "selected", "isolated", "unknown", ""); notice != "" {
		t.Fatalf("expired catalogue produced a notice: %s", notice)
	}
	path, _ := hostObservationPath("target")
	data, err := os.ReadFile(path)
	if err != nil || bytes.Contains(data, []byte("/private/")) {
		t.Fatalf("cache retained account paths: %s (%v)", data, err)
	}
	changed := h
	changed.State = "/other/state"
	if got := loadHostObservation(changed, "target"); got.Facts != nil || got.Models != nil {
		t.Fatal("observations survived endpoint change")
	}
}

func TestOpencodeReadinessIsModelScoped(t *testing.T) {
	t.Setenv("CX_HOME", t.TempDir())
	h := endpoint{State: "/fixture/state"}
	hs := endpoints{"target": h}
	now := observationTime(t.Context())
	seedEngineFacts(t, hs, "target", "opencode", "/fixture/opencode", "logged_out", now)
	seedModelCatalogue(t, hs, "target", "", "isolated", "opencode", []modelInfo{{ID: "anonymous/free", Efforts: []string{"small"}}}, now)
	for _, tc := range []struct {
		model, effort string
		notice        bool
	}{
		{"anonymous/free", "small", false}, {"anonymous/free", "invalid", true}, {"disconnected/model", "", true},
	} {
		if err := checkSubmissionEngine(t.Context(), hs, h, "target", "opencode", "", tc.model, tc.effort, defaultSandbox, true); err != nil {
			t.Fatalf("%+v: %v", tc, err)
		}
		notice := cachedModelNotice(t.Context(), h, "target", "opencode", "", "isolated", tc.model, tc.effort)
		if (notice != "") != tc.notice {
			t.Fatalf("%+v: %s", tc, notice)
		}
	}
	// An arbitrary integration's login cannot establish another provider's access.
	seedEngineFacts(t, hs, "target", "opencode", "/fixture/opencode", "logged_in", now.Add(time.Millisecond))
	if notice := cachedModelNotice(t.Context(), h, "target", "opencode", "", "isolated", "disconnected/model", ""); notice == "" {
		t.Fatal("unrelated integration suppressed the model notice")
	}
}

func TestRestartRefusalPreservesResultMarker(t *testing.T) {
	f, _, _ := engineObservationFixture(t, `{"default_profile":"","engines":{"claude":{"path":"/fixture/claude","login_status":"logged_out"}}}`)
	writeCredentialFixture(t, filepath.Join(f.home, "claim.json"), `{"run_id":"fixture","directory":"fixture","engine":"claude","status":"done","sandbox":"workspace-write"}`, 0600)
	marker, err := resultMarker("target", "p/job")
	if err != nil {
		t.Fatal(err)
	}
	before := resultReference{Generation: "fixture", Turn: 1, Epoch: 7}
	for _, args := range [][]string{
		{"resume", "target:p/job"},
		{"say", "target:p/job", "continue"},
		{"agent", "--continue", "target:p/job", "continue"},
	} {
		if err = writeJSON(marker, before); err != nil {
			t.Fatal(err)
		}
		_, diag := cliStreams(t, 2, nil, f.cx, args...)
		if !strings.Contains(diag, "logged_out") {
			t.Fatal(diag)
		}
		after, readErr := readResultReference(marker)
		if readErr != nil || after != before {
			t.Fatalf("refusal changed result reference: %+v %v", after, readErr)
		}
	}
}

func TestCommandRestartUsesStatusEngine(t *testing.T) {
	f := newControllerFixture(t)
	cliOutput(t, 0, nil, f.cx, "exec", "local", "--tag", "command", "--wait", "--timeout", "5s", "--", "/bin/sh", "-c", "exit 0")
	hs, err := loadEndpoints()
	if err != nil {
		t.Fatal(err)
	}
	info, err := getJobClaimInfo(t.Context(), hs["local"], "p/command")
	if err != nil || info.Engine != "cmd" {
		t.Fatalf("command claim did not use status engine: %+v %v", info, err)
	}
	_, diag := cliStreams(t, 1, nil, f.cx, "resume", "local:p/command")
	if strings.Contains(diag, "job engine unavailable") || len(loadHostObservation(hs["local"], "local").Facts) != 0 {
		t.Fatal(diag)
	}
}

func TestHostFactsUseExecutionEnvironment(t *testing.T) {
	f := newControllerFixture(t)
	root := os.Getenv("CXRUN_STATE")
	writeCredentialFixture(t, filepath.Join(root, "host.env"), "FIXTURE_AUTH=fixture-account\nPATH=${PATH}\n", 0600)
	writeCredentialFixture(t, filepath.Join(root, "host.json"), `{"env_file":"host.env","default_profile":"other","profiles":{"other":{"engine_homes":{"claude":"other-account"}},"unused":{"engine_homes":{"claude":"unused-account"}}}}`, 0600)
	record := filepath.Join(f.home, "logins")
	t.Setenv("CX_LOGIN_RECORD", record)
	writeCredentialFixture(t, filepath.Join(f.home, ".local", "bin", "claude"), `#!/bin/sh
echo "$CLAUDE_CONFIG_DIR" >> "$CX_LOGIN_RECORD"
case "$PATH" in */.local/bin:*) ;; *) echo '{"loggedIn":false}'; exit 0;; esac
if [ "$FIXTURE_AUTH" = fixture-account ]; then echo '{"loggedIn":true}'; else echo '{"loggedIn":false}'; fi
`, 0700)
	t.Setenv("PATH", f.home)
	cliOutput(t, 0, nil, f.cx, "hosts", "local", "--json")
	b, err := os.ReadFile(record)
	if err != nil || bytes.Contains(b, []byte("unused-account")) {
		t.Fatalf("hosts probed unrelated profile: %s %v", b, err)
	}
	hs, err := loadEndpoints()
	if err != nil {
		t.Fatal(err)
	}
	sample := loadHostObservation(hs["local"], "local")
	for _, profile := range []string{"", "other"} {
		if sample.Facts[observationKey(profile, "claude")].Data.state() != "logged_in" {
			t.Fatalf("env_file not used for profile %q", profile)
		}
	}
	writeCredentialFixture(t, record, "", 0600)
	out := cliOutput(t, 0, nil, f.cx, "node", "facts", "--engine", "claude", "--profile", "other")
	b, err = os.ReadFile(record)
	if err != nil || strings.Count(string(b), "\n") != 1 || !bytes.Contains(b, []byte("other-account")) {
		t.Fatalf("selected facts probed additional accounts/engines: %s (%v), %s", b, err, out)
	}
}

func TestEngineCheckJoinsCancellation(t *testing.T) {
	started := make(chan struct{})
	wait, stop := startEngineCheck(t.Context(), func(ctx context.Context) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	})
	<-started
	stop()
	if err := wait(); !errors.Is(err, context.Canceled) {
		t.Fatalf("check not joined: %v", err)
	}
}

func TestSubmissionOverlapsFactsAndSnapshot(t *testing.T) {
	f, _, _ := engineObservationFixture(t, `{"default_profile":"","engines":{"claude":{"path":"/fixture/claude","login_status":"logged_out"}}}`)
	source := t.TempDir()
	writeCredentialFixture(t, filepath.Join(source, "source.txt"), "fixture input\n", 0600)
	prompt := filepath.Join(f.home, "prompt")
	writeCredentialFixture(t, prompt, "fixture", 0600)
	writeCredentialFixture(t, filepath.Join(f.home, "block-facts"), "", 0600)
	store := filepath.Join(t.TempDir(), "snapshot")
	t.Setenv("CX_SNAPSHOT_STORE", store)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	cmd := exec.CommandContext(ctx, f.cx, "run", "target", source, "overlap", prompt, "--engine", "claude", "--context", "none")
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatal(err)
	}
	done := make(chan struct{})
	var waitErr error
	go func() {
		waitErr = cmd.Wait()
		close(done)
	}()
	waited := false
	defer func() {
		_ = os.WriteFile(filepath.Join(f.home, "release-facts"), nil, 0600)
		cancel()
		if !waited {
			<-done
		}
	}()
	if err := awaitFixtureFile(ctx, filepath.Join(f.home, "facts-started")); err != nil {
		t.Fatal(err)
	}
	// Freeze must finish without the blocked facts response.
	if err := awaitFixtureFile(ctx, filepath.Join(store, "manifests")); err != nil {
		t.Fatalf("snapshot waited for facts: %v", err)
	}
	writeCredentialFixture(t, filepath.Join(f.home, "release-facts"), "", 0600)
	<-done
	waited = true
	if exit, ok := errors.AsType[*exec.ExitError](waitErr); !ok || exit.ExitCode() != 2 || !strings.Contains(out.String(), "logged_out") {
		t.Fatalf("joined preflight: %v: %s", waitErr, &out)
	}
	for _, args := range observationCalls(t, f) {
		if args[0] != "facts" {
			t.Fatalf("refused submission uploaded or dispatched: %v", args)
		}
	}
}

func TestLocalObservationIdentityIncludesEnvironment(t *testing.T) {
	h := endpoint{}
	for _, key := range []string{"PATH", "XDG_DATA_HOME", "XDG_CONFIG_HOME", "ANTHROPIC_API_KEY"} {
		t.Run(key, func(t *testing.T) {
			before := hostObservationKey(h)
			t.Setenv(key, "fixture-distinct-environment")
			if after := hostObservationKey(h); after == before || strings.Contains(after, "fixture") {
				t.Fatalf("%s missing or disclosed in identity", key)
			}
		})
	}
}

func TestUnknownDefaultProfileBackoff(t *testing.T) {
	f, hs, _ := engineObservationFixture(t, `{"default_profile":null,"engines":null}`)
	ctx := clockContext(t.Context(), timeshim.NewFake(time.Now().UTC()))
	seedEngineFacts(t, hs, "target", "codex", "", "", observationTime(ctx))
	for range 2 {
		if err := checkSubmissionEngine(ctx, hs, hs["target"], "target", "codex", "", "", "", defaultSandbox, true); err != nil {
			t.Fatal(err)
		}
	}
	if calls := observationCalls(t, f); len(calls) != 1 {
		t.Fatalf("old denial bypassed unknown-default backoff: %v", calls)
	}
}

func TestObservationWindowsEnvironmentNames(t *testing.T) {
	first := localObservationEnvironment([]string{"Path=one", "Xdg_Data_Home=data", "Anthropic_Api_Key=secret"}, true)
	same := localObservationEnvironment([]string{"PATH=one", "XDG_DATA_HOME=data", "ANTHROPIC_API_KEY=secret"}, true)
	changed := localObservationEnvironment([]string{"Path=two", "Xdg_Data_Home=data", "Anthropic_Api_Key=secret"}, true)
	if !slices.Equal(first, same) || slices.Equal(first, changed) {
		t.Fatal("Windows identity did not follow case-insensitive variable names")
	}
}

func TestSubmissionSnapshotFailureCancelsCheck(t *testing.T) {
	f, _, _ := engineObservationFixture(t, `{"default_profile":"","engines":{"claude":{"path":"/fixture/claude","login_status":"logged_out"}}}`)
	prompt := filepath.Join(f.home, "prompt")
	writeCredentialFixture(t, prompt, "fixture", 0600)
	_, diag := cliStreams(t, 2, nil, f.cx, "run", "target", f.home, "bad-snapshot", prompt,
		"--engine", "claude", "--snapshot", "invalid")
	if !strings.Contains(diag, "invalid pinned snapshot") {
		t.Fatalf("snapshot failure was replaced by probe outcome: %s", diag)
	}
}
