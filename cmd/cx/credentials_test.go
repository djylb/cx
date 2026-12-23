package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestParseEnvFile(t *testing.T) {
	got, err := parseEnvFile(" # comment\r\n\r\nA=\n B = 'literal # text' \nC=\"$HOME ${X} = hi\"\nC=$OTHER # literal\n")
	want := map[string]string{"A": "", "B": " 'literal # text' ", "C": "$OTHER # literal"}
	if err != nil || !maps.Equal(got, want) {
		t.Fatalf("parse got %#v, %v", got, err)
	}
	if _, err := parseEnvFile("bad line containing confidential text"); err == nil ||
		err.Error() != "invalid env_file assignment on line 1" {
		t.Fatalf("invalid assignment diagnostic: %v", err)
	}
}

func TestCredentialFilterAcrossWrites(t *testing.T) {
	filter, err := newSecretFilter(map[string]string{"A": "secret-", "B": "secret-value", "C": "测试"})
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	w := &filteredOutput{dst: &out, filter: filter}
	for _, part := range []string{"before sec", "ret-", "value after ", "测", "试"} {
		if _, err := w.Write([]byte(part)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.flush(len(w.pending)); err != nil || out.String() != "before [REDACTED] after [REDACTED]" {
		t.Fatalf("got %q, %v", out.String(), err)
	}
}

func TestCredentialFilterProtocolFields(t *testing.T) {
	dir := t.TempDir()
	filter, err := newSecretFilter(map[string]string{
		"FIELD": "id", "METHOD": "item/commandExecution/requestApproval",
		"TURN_METHOD": "turn/completed", "ITEM_TYPE": "agentMessage",
		"TURN_ID": "turn-fixture", "REQUEST_ID": "request-fixture",
		"STATE": "completed", "REPORT_STATE": "DONE", "FAILURE": "FAILED",
	})
	if err != nil {
		t.Fatal(err)
	}
	log, err := os.Create(filepath.Join(dir, "progress.log"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeBestEffort(log) })
	events, err := os.Create(filepath.Join(dir, "events.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeBestEffort(events) })
	r := runner{
		dir: dir, log: log, events: events, srv: &server{},
		c: config{secret: filter, Approval: time.Second}, s: status{Thread: "thread-fixture"},
	}
	startFixtureWriter(t, &r)
	read := func(raw string) message {
		t.Helper()
		m, readErr := r.read(frame{raw: []byte(raw)})
		if readErr != nil {
			t.Fatal(readErr)
		}
		return m
	}
	request := read(`{"id":"request-fixture","method":"item/commandExecution/requestApproval","params":{"reason":"reveal request-fixtur\u0065","permissions":{"id":"request-fixture"}}}`)
	if len(r.s.Approvals) != 1 || string(r.s.Approvals[0].ID) != `"request-fixture"` ||
		r.s.Approvals[0].Method != request.Method || r.s.Approvals[0].Reason != "reveal "+hiddenValue ||
		string(r.s.Approvals[0].Permissions) != `{"id":"request-fixture"}` {
		t.Fatalf("approval lost control metadata or redaction: %+v", r.s.Approvals)
	}
	if !strings.Contains(r.s.Approvals[0].Summary, `"reason":"reveal [REDACTED]"`) {
		t.Fatalf("unfiltered approval summary: %s", r.s.Approvals[0].Summary)
	}
	read(`{"method":"serverRequest/resolved","params":{"requestId":"request-fixture"}}`)
	if len(r.s.Approvals) != 0 {
		t.Fatal("resolution did not match the original request ID")
	}
	read(`{"method":"turn/started","params":{"turn":{"id":"turn-fixture","status":"inProgress"}}}`)
	read(`{"method":"item/completed","params":{"turnId":"turn-fixture","item":{"type":"commandExecution","id":"id","status":"completed","command":"echo request-fixture","exitCode":1}}}`)
	read(`{"method":"item/completed","params":{"turnId":"turn-fixture","item":{"type":"fileChange","id":"id","status":"completed","changes":[{"path":"dir/request-fixture","kind":{"type":"add"}}]}}}`)
	call := read(`{"method":"item/tool/call","params":{"arguments":{"opaque":["request-fixture"],"threadId":"turn-fixture","status":"completed"}}}`)
	if !strings.Contains(string(call.Params), `"opaque":["request-fixture"]`) {
		t.Fatal("tool arguments changed before dispatch")
	}
	read(`{"method":"turn/completed","params":{"turn":{"id":"turn-fixture","status":"completed","items":[{"type":"agentMessage","text":"STATUS: DONE\r\nagentMessage completed turn-fixture"}]}}}`)
	response := read(`{"id":"request-fixture","result":{"id":"turn-fixture","status":"completed","text":"request-fixture"}}`)
	if string(response.ID) != `"request-fixture"` || !strings.Contains(string(response.Result), `"text":"request-fixture"`) {
		t.Fatal("the message used for dispatch was filtered")
	}
	if r.s.Turn != "turn-fixture" || r.s.LastCompleted != r.s.Turn || r.s.CompletedStatus != "completed" ||
		r.s.FailedCommand == nil || r.s.FailedCommand.Command != "echo "+hiddenValue {
		t.Fatalf("unexpected persisted state: %+v", r.s)
	}
	report, err := readTurnReport(t.Context(), dir, r.s.LastCompleted)
	if err != nil || string(report) != "STATUS: DONE\r\n[REDACTED] [REDACTED] [REDACTED]" {
		t.Fatalf("unexpected report %q: %v", report, err)
	}
	progress, err := os.ReadFile(log.Name())
	if err != nil || !bytes.Contains(progress, []byte("\tturn/completed\tturn-fixture completed\n")) ||
		!bytes.Contains(progress, []byte("\tturn/started\tturn-fixture\n")) {
		t.Fatalf("progress changed control data: %s (%v)", progress, err)
	}
	records, err := os.ReadFile(events.Name())
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		`"path":"dir/[REDACTED]"`,
		`"arguments":{"opaque":["[REDACTED]"],"status":"completed","threadId":"turn-fixture"}`,
	} {
		if !bytes.Contains(records, []byte(want)) {
			t.Fatalf("event capture missing %s", want)
		}
	}
	lines := bytes.Split(bytes.TrimSpace(records), []byte("\n"))
	var captured struct{ Params struct{ Turn turn } }
	if err = json.Unmarshal(lines[len(lines)-1], &captured); err != nil {
		t.Fatal(err)
	}
	got := captured.Params.Turn
	if got.ID != "turn-fixture" || got.Status != "completed" || len(got.Items) != 1 ||
		got.Items[0].Type != "agentMessage" || got.Items[0].Text != string(report) {
		t.Fatalf("captured turn lost control data or output filtering: %+v", got)
	}
	read(`{"method":"turn/completed","params":{"turn":{"id":"second-turn","status":"failed","error":{"message":"FAILED request-fixture"}}}}`)
	report, err = readTurnReport(t.Context(), dir, r.s.LastCompleted)
	if err != nil || !bytes.HasPrefix(report, []byte("STATUS: FAILED\n[REDACTED] [REDACTED]\n")) {
		t.Fatalf("failed report changed control data or leaked output: %s (%v)", report, err)
	}
}

func credentialCLI(t *testing.T, f controllerFixture, code int, args ...string) (string, string) {
	t.Helper()
	ctx, cancel := fixtureContext(t)
	defer cancel()
	cmd := exec.CommandContext(ctx, f.cx, args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != code {
		t.Fatalf("%v: wanted exit %d, got %v\n%s\n%s", args, code, err, out, stderr.Bytes())
	}
	return string(out), stderr.String()
}

func writeCredentialFixture(t *testing.T, path, data string, mode fs.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(data), mode); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
}

// The final status is visible before the runner removes its scratch tree.
// Wait for that removal so the scan still fails on every unexpected I/O error.
func awaitCredentialFixtureCleanup(t *testing.T, root string, jobs ...string) {
	t.Helper()
	ctx, cancel := fixtureContext(t)
	defer cancel()
	for _, job := range jobs {
		if err := awaitRemovedFixtureFile(ctx, filepath.Join(root, job, jobTempDir)); err != nil {
			t.Fatalf("waiting for %s scratch cleanup: %v", job, err)
		}
	}
}

func assertJobHasNoCredential(t *testing.T, root string, credentials ...string) {
	t.Helper()
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil || !entry.Type().IsRegular() {
			return walkErr
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for _, value := range credentials {
			if bytes.Contains(b, []byte(value)) {
				return fmt.Errorf("credential reached %s", path)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestCommandJobPathCLI(t *testing.T) {
	f := newControllerFixture(t)
	root := os.Getenv("CXRUN_STATE")
	const tool = "cx-fixture-path-tool"
	const shimTool = "cx-fixture-shim-only"
	install := func(dir, message string) string {
		path := filepath.Join(dir, tool)
		writeCredentialFixture(t, path, "#!/bin/sh\nprintf '%s\\n' "+message+"\n", 0700)
		return path
	}
	ambient := filepath.Join(f.home, "ambient")
	host := filepath.Join(f.home, "private-host-toolchain")
	profile := filepath.Join(f.home, "private-profile-toolchain")
	override := filepath.Join(f.home, "override")
	oldTool := install(ambient, "ambient")
	install(host, "host")
	install(profile, "profile")
	install(override, "override")
	mise := filepath.Join(f.home, "fixture-mise")
	t.Setenv("MISE_DATA_DIR", mise)
	writeCredentialFixture(t, filepath.Join(mise, "shims", shimTool), "#!/bin/sh\nprintf 'shim\\n'\n", 0700)
	t.Setenv("PATH", ambient+":"+os.Getenv("PATH"))
	writeCredentialFixture(t, filepath.Join(root, "host.json"), `{
		"min_free_bytes":0,"env_file":"host.env","default_profile":"shared",
		"profiles":{"shared":{},"isolated":{"env_file":"profile.env"}}
	}`, 0600)
	writeCredentialFixture(t, filepath.Join(root, "host.env"), "PRIVATE_PATH="+host+"\nPATH=${PRIVATE_PATH}:${PATH}\nAPI_TOKEN=private-token-fixture\n", 0600)
	writeCredentialFixture(t, filepath.Join(root, "profile.env"), "PATH="+profile+"\n", 0600)

	for _, tc := range []struct {
		tag, want  string
		opts, argv []string
	}{
		{"host-direct", "host", nil, []string{tool}},
		{"host-shell", "host", nil, []string{"/bin/sh", "-ec", tool}},
		{"host-shim-expansion", "shim", nil, []string{shimTool}},
		{"profile-direct", "profile", []string{"--profile", "isolated"}, []string{tool}},
		{"override-direct", "override", []string{"--profile", "isolated", "--env", "PATH=" + override}, []string{tool}},
		{"absolute-direct", "ambient", nil, []string{oldTool}},
	} {
		t.Run(tc.tag, func(t *testing.T) {
			args := append([]string{"exec", "local", "--tag", tc.tag, "--wait", "--timeout", "10s"}, tc.opts...)
			out, _ := credentialCLI(t, f, 0, append(append(args, "--"), tc.argv...)...)
			if strings.TrimSpace(out) != tc.want {
				t.Fatalf("stdout = %q, want %q", out, tc.want)
			}
		})
	}
	source := filepath.Join(f.home, "snapshot-input")
	writeCredentialFixture(t, filepath.Join(source, "input.txt"), "snapshot payload\n", 0600)
	for _, tc := range []struct {
		tag, want string
		opts      []string
	}{
		{"snapshot-default-path", "host", nil},
		{"snapshot-override-path", "override", []string{"--env", "PATH=" + override, "--reuse"}},
	} {
		args := append([]string{"run", "local", source, tc.tag, "--cmd", "--timeout", "10s"}, tc.opts...)
		credentialCLI(t, f, 0, append(args, "--", tool)...)
		credentialCLI(t, f, 0, "wait", "p/"+tc.tag, "--timeout", "10s")
		out := fixtureCLI(t, 10, "log", "--job", "p/"+tc.tag, "0")
		if strings.TrimSpace(out) != tc.want {
			t.Fatalf("%s stdout = %q, want %q", tc.tag, out, tc.want)
		}
	}
	report, diag := credentialCLI(t, f, 0, "doctor", "local", "--lookup", tool, "--json")
	if strings.Contains(report+diag, host) || strings.Contains(report+diag, profile) || strings.Contains(report+diag, "private-token-fixture") {
		t.Fatal("doctor exposed a private environment value")
	}
	type row struct {
		Source string
		Lookup struct {
			Name  string
			Found bool
			Entry int `json:"path_entry"`
		}
	}
	var view map[string]struct {
		Path struct {
			row
			Default  string `json:"default_profile"`
			Base     row
			Profiles map[string]row
		} `json:"job_path"`
	}
	if err := json.Unmarshal([]byte(report), &view); err != nil {
		t.Fatal(err)
	}
	path := view["local"].Path
	if path.Default != "shared" || path.Profiles["shared"].Source != "host_env_file" || path.Profiles["isolated"].Source != "profile_env_file" {
		t.Fatalf("unexpected job PATH sources: %+v", path)
	}
	for _, item := range []row{path.row, path.Profiles["shared"], path.Profiles["isolated"]} {
		if item.Lookup.Name != tool || !item.Lookup.Found || item.Lookup.Entry != 1 {
			t.Fatalf("unexpected tool lookup: %+v", item)
		}
	}
	cfg, err := readHostConfig(root)
	if err != nil {
		t.Fatal(err)
	}
	inherited := os.Getenv("PATH")
	shim := jobPathDoctor(root, cfg, shimTool)
	if lookup := shim["lookup"].(fields); lookup["path_entry"] != 2 || os.Getenv("PATH") != inherited {
		t.Fatalf("expanded toolchain lookup = %+v", lookup)
	}
	credentialCLI(t, f, 0, "host", "local", "--set", "default_profile=isolated")
	report, _ = credentialCLI(t, f, 0, "doctor", "local", "--json")
	if err := json.Unmarshal([]byte(report), &view); err != nil {
		t.Fatal(err)
	}
	path = view["local"].Path
	if path.Default != "isolated" || path.Source != "profile_env_file" || path.Base.Source != "host_env_file" {
		t.Fatalf("default profile is not the primary job PATH: %+v", path)
	}
	for _, path := range []string{"", ".", "ambient"} {
		if found, _ := lookupJobPath(tool, path, ""); found != "" {
			t.Fatalf("PATH %q resolved %q outside its absolute entries", path, found)
		}
	}
}

func TestCommandEnvironmentUsesTargetCaseRules(t *testing.T) {
	entries := []string{"Path=first", "PATHEXT=.FIRST", "PATH=last", "PathExt=.LAST"}
	args := []string{"local", "--reuse"}
	for _, entry := range entries {
		args = append(args, "--env", entry)
	}
	args = append(args, "--", "fixture-tool")
	parsed, err := parseCtl("exec", args)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		platform string
		want     map[string]string
	}{
		{"windows/amd64", map[string]string{"PATH": "last", "PATHEXT": ".LAST"}},
		{"linux/amd64", map[string]string{"Path": "first", "PATH": "last", "PATHEXT": ".FIRST", "PathExt": ".LAST"}},
	} {
		h := endpoint{SSH: "fixture", Platform: tc.platform}
		got, lookupErr := reuseCommandEnv(t.Context(), h, parsed.env)
		if lookupErr != nil {
			t.Fatal(lookupErr)
		}
		if !maps.Equal(got, tc.want) {
			t.Fatalf("%s overrides = %v, want %v", tc.platform, got, tc.want)
		}
	}
}

func TestCredentialProfilesCommandCLI(t *testing.T) {
	f := newControllerFixture(t)
	t.Setenv("CLAUDE_CODE_HOST_SESSION_ID", "local_x")
	root := os.Getenv("CXRUN_STATE")
	hostValue := "fixture-host-value-unique"
	profileValue := "fixture-profile-value-unique"
	writeCredentialFixture(t, filepath.Join(root, "host.env"), "AUTH_VALUE="+hostValue+"\nHOST_ONLY=host-side\n", 0600)
	writeCredentialFixture(t, filepath.Join(root, "second.env"), "AUTH_VALUE="+profileValue+"\nCODEX_HOME=wrong-value\n", 0644)
	writeCredentialFixture(t, filepath.Join(root, "host.json"), `{
		"min_free_bytes":0,"env_file":"host.env","default_profile":"first",
		"profiles":{"first":{"engine_homes":{"codex":"first-account"}},"second":{"engine_homes":{"codex":"second-account","claude":"second-claude"},"env_file":"second.env"},"missing":{"env_file":"absent.env"}}
	}`, 0600)
	for _, tc := range []struct {
		tag, profile, check, echo string
	}{
		{"defaults", "", `test "${CODEX_HOME##*/}" = first-account && test -n "$HOST_ONLY"`, hiddenValue},
		{"override", "second", `test "${CODEX_HOME##*/}" = second"-account" && test "${CLAUDE_CONFIG_DIR##*/}" = second-claude && test -z "${HOST_ONLY:-}"`, hiddenValue},
		{"skipped", "missing", `test -z "${AUTH_VALUE:-}" && test -z "${HOST_ONLY:-}"`, ""},
	} {
		var args []string
		if tc.profile != "" {
			args = []string{"--profile", tc.profile}
		}
		out, _ := credentialCLI(t, f, 0, append(append([]string{"exec", "local", "--tag", tc.tag, "--wait", "--timeout", "2m"}, args...), "--", "/bin/sh", "-ec", tc.check+`; printf '%s' "$AUTH_VALUE"`)...)
		if out != tc.echo {
			t.Fatalf("unexpected output for %s", tc.tag)
		}
		awaitCredentialFixtureCleanup(t, root, filepath.Join("p", tc.tag))
		assertJobHasNoCredential(t, filepath.Join(root, "p", tc.tag), profileValue, hostValue, "wrong-value", "host-side")
		assertJobHasNoCredential(t, filepath.Join(root, ".work", "p", tc.tag), profileValue, hostValue, "wrong-value", "host-side")
	}
	if _, diag := credentialCLI(t, f, 1, "exec", "local", "--profile", "unknown", "--", "/usr/bin/true"); !strings.Contains(diag, "unknown profile") {
		t.Fatal(diag)
	}
	if _, diag := credentialCLI(t, f, 1, "run", "local", t.TempDir(), "reject", "--cmd", "--profile", "unknown", "--", "/usr/bin/true"); !strings.Contains(diag, "unknown profile") {
		t.Fatal(diag)
	}
	for _, args := range [][]string{
		{"ls", "--json"}, {"overview", "--json"}, {"show", "p/override", "--json"},
	} {
		out, _ := credentialCLI(t, f, 0, args...)
		if !strings.Contains(out, `"profile":"second"`) || strings.Contains(out, "second-account") {
			t.Fatalf("%v: %s", args, out)
		}
	}
	for _, args := range [][]string{{"ls"}, {"overview"}} {
		out, _ := credentialCLI(t, f, 0, args...)
		if !strings.Contains(out, "second") || strings.Contains(out, "second-account") {
			t.Fatalf("%v: %s", args, out)
		}
	}
	events := fixtureCLI(t, 0, "events", "--job", "p/override")
	if !strings.Contains(events, `"method":"env_file/loaded","params":{"keys":["AUTH_VALUE","CODEX_HOME"]}`) {
		t.Fatal(events)
	}
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("CX_FIXTURE_CODEX", binary)
	writeCredentialFixture(t, filepath.Join(f.home, "codex"), `#!/bin/sh
if [ "$1" = app-server ]; then exec "$CX_FIXTURE_CODEX" "$@"; fi
case "${CODEX_HOME##*/}" in
first-account) echo 'Logged in'; exit 0;;
*) echo 'Not logged in'; exit 1;;
esac
`, 0700)
	writeCredentialFixture(t, filepath.Join(f.home, "claude"), "#!/bin/sh\nprintf '%s\\n' '{\"loggedIn\":false}'\n", 0700)
	t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
	out, _ := credentialCLI(t, f, 0, "doctor", "local", "--json")
	var report map[string]struct {
		Profiles map[string]struct {
			Engines map[string]struct {
				LoginStatus *string `json:"login_status"`
			}
		}
	}
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatal(out, err)
	}
	for profile, want := range map[string][2]string{"first": {"logged_in", "logged_out"}, "second": {"logged_out", "logged_out"}} {
		engines := report["local"].Profiles[profile].Engines
		codex, claude := engines["codex"].LoginStatus, engines["claude"].LoginStatus
		if codex == nil || *codex != want[0] || claude == nil || *claude != want[1] {
			t.Fatalf("%s login states in %s", profile, out)
		}
	}
	for _, want := range []string{`"mode":"0644"`,
		`env_file permissions are broader than 0600`, `env_file missing; runner skips it`} {
		if !strings.Contains(out, want) {
			t.Fatalf("doctor missing %q in %s", want, out)
		}
	}
	if strings.Contains(out, profileValue) || strings.Contains(out, hostValue) {
		t.Fatal("doctor disclosed a credential")
	}
	_, diag := credentialCLI(t, f, 0, "exec", "local", "--wait", "--env", "MY_API_KEY=mock-cli-input", "--", "/usr/bin/true")
	if !strings.Contains(diag, "MY_API_KEY looks like a credential; put it in the executor env_file instead") || strings.Contains(diag, "mock-cli-input") {
		t.Fatal(diag)
	}
}

func TestCredentialProfilesAgentResumeCLI(t *testing.T) {
	f := newControllerFixture(t)
	t.Setenv("CLAUDE_CODE_HOST_SESSION_ID", "local_x")
	t.Setenv("FIXMODE", "credential")
	t.Setenv("CX_POLICY_DIR", f.home)
	root := os.Getenv("CXRUN_STATE")
	work := t.TempDir()
	prompt := filepath.Join(f.home, "prompt")
	writeCredentialFixture(t, prompt, "", 0600)
	writeCredentialFixture(t, filepath.Join(f.home, "preamble.md"), "", 0600)
	value := "fixture-mock-auth-codex"
	writeCredentialFixture(t, filepath.Join(root, "account.env"), "AUTH_VALUE="+value+"\n", 0600)
	hostJSON := filepath.Join(root, "host.json")
	hostConfig := func(defaultName string) string {
		return fmt.Sprintf(`{"min_free_bytes":0,"default_profile":%q,"profiles":{
			"first":{"engine_homes":{"codex":"first-account"},"env_file":"account.env"},"second":{"engine_homes":{"codex":"second-account"}}
		}}`, defaultName)
	}
	writeCredentialFixture(t, hostJSON, hostConfig("first"), 0600)
	wrapper := `#!/bin/sh
set -eu
test "${CODEX_HOME##*/}" = first-account
test "$AUTH_VALUE" = "$CX_FIXTURE_AUTH"
printf '%s\n' "$AUTH_VALUE" >&2
exec "$CX_FIXTURE_CODEX" "$@"
`
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("CX_FIXTURE_CODEX", exe)
	t.Setenv("CX_FIXTURE_AUTH", value)
	writeCredentialFixture(t, filepath.Join(f.home, "codex"), wrapper, 0700)
	t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("CX_CONTEXT_DIR", t.TempDir())
	input := filepath.Join(f.home, "input.json")
	writeCredentialFixture(t, input, `[{"type":"text","text":"task","nested":{"SomeToken":"mock-input-value","PASSWORD":"mock-input-value"}}]`, 0600)
	_, diag := credentialCLI(t, f, 0, "run", "local", work, "agent", prompt, "--inplace", "--idle-exit", "250ms", "--input-json", "@"+input)
	for _, key := range []string{"SomeToken", "PASSWORD"} {
		if !strings.Contains(diag, key+" looks like a credential; put it in the executor env_file instead") || strings.Contains(diag, "mock-input-value") {
			t.Fatal(diag)
		}
	}
	ctx, cancel := fixtureContext(t)
	defer cancel()
	h := &testRuns{t: t, ctx: ctx, root: root}
	id := "p/agent"
	h.await(id, func(s status) bool { return s.State == "done" && s.Finished == 1 && s.Profile == "first" })
	writeCredentialFixture(t, hostJSON, hostConfig("second"), 0600)
	_, diag = credentialCLI(t, f, 1, "resume", id, "--profile", "second")
	if !strings.Contains(diag, "resume uses the original profile") {
		t.Fatal(diag)
	}
	credentialCLI(t, f, 0, "resume", id, "--profile", "first")
	h.await(id, func(s status) bool { return s.State == "done" && s.Generation >= 2 && s.Profile == "first" })
	// A fork of the old job should also retain the first account despite the changed default.
	credentialCLI(t, f, 0, "fork", id, "--job", "child", "--through", "first")
	h.await("p/child", func(s status) bool { return s.Thread == "child" && s.Profile == "first" })
	h.await("p/child", func(s status) bool { return s.State == "done" })
	awaitCredentialFixtureCleanup(t, root, id, "p/child")
	assertJobHasNoCredential(t, filepath.Join(root, "p"), value)
	assertJobHasNoCredential(t, filepath.Join(root, ".work", "p"), value)
}

func TestCredentialProfilesClaudeCLI(t *testing.T) {
	f := newControllerFixture(t)
	t.Setenv("CLAUDE_CODE_HOST_SESSION_ID", "local_x")
	t.Setenv("CX_CONTEXT_DIR", t.TempDir())
	root := os.Getenv("CXRUN_STATE")
	value := "fixture-mock-auth-claude"
	writeCredentialFixture(t, filepath.Join(root, "profile.env"), "AUTH_VALUE="+value+"\nTYPE_COLLISION=result\nID_COLLISION=fixture-session\n", 0600)
	writeCredentialFixture(t, filepath.Join(root, "host.json"), `{
		"min_free_bytes":0,"profiles":{"claude-test":{"engine_homes":{"claude":"claude-home"},"env_file":"profile.env"}}
	}`, 0600)
	fake := `#!/bin/sh
set -eu
test "${CLAUDE_CONFIG_DIR##*/}" = claude-home
test "$AUTH_VALUE" = "$CX_FIXTURE_AUTH"
if [ "$1" = auth ]; then echo '{"loggedIn":true}'; exit 0; fi
test "$GOMAXPROCS" = 2
test "$UV_THREADPOOL_SIZE" = 3
read -r input
printf '%s\n' "$AUTH_VALUE" >&2
printf '{"type":"result","session_id":"fixture-session","result":"%s"}\n' "$AUTH_VALUE"
`
	t.Setenv("CX_FIXTURE_AUTH", value)
	writeCredentialFixture(t, filepath.Join(f.home, "claude"), fake, 0700)
	t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
	out, _ := credentialCLI(t, f, 0, "agent", "--host", "local", "--dir", t.TempDir(), "--tag", "claude", "--env", "GOMAXPROCS=2", "--env", "UV_THREADPOOL_SIZE=3", "--profile", "claude-test", "--engine", "claude", "--inplace", "--idle-exit", "250ms", "task")
	if strings.Contains(out, value) || !strings.Contains(out, hiddenValue) {
		t.Fatal("expected redacted Claude result")
	}
	ctx, cancel := fixtureContext(t)
	defer cancel()
	h := &testRuns{t: t, ctx: ctx, root: root}
	h.await("p/claude", func(s status) bool {
		return s.State == "done" && s.Profile == "claude-test" && s.Thread == "fixture-session"
	})
	awaitCredentialFixtureCleanup(t, root, "p/claude")
	assertJobHasNoCredential(t, filepath.Join(root, "p", "claude"), value)
	assertJobHasNoCredential(t, filepath.Join(root, ".work", "p", "claude"), value)
}
