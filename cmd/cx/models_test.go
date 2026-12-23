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
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestModelsCodexPaginationAndUnknowns(t *testing.T) {
	pages := []string{
		`{"data":[{"id":"display-id","model":"select-this","supportedReasoningEfforts":[{"reasoningEffort":"future-effort"}],"defaultReasoningEffort":"future-effort"},{"id":"unknown"},{"id":"empty","supportedReasoningEfforts":[]}],"nextCursor":"page-two"}`,
		`{"data":[{"id":"last","supportedReasoningEfforts":[{}],"defaultReasoningEffort":"","hidden":true}],"nextCursor":null}`,
	}
	var cursors []string
	query := func(ctx context.Context, method string, params, result any) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if method != "model/list" {
			t.Fatalf("unexpected operation %s", method)
		}
		p := params.(fields)
		if p["includeHidden"] != true {
			t.Fatal("model/list must include hidden models")
		}
		if cursor := p["cursor"].(*string); cursor != nil {
			cursors = append(cursors, *cursor)
		}
		page := pages[0]
		pages = pages[1:]
		return json.Unmarshal([]byte(page), result)
	}
	got, err := readCodexModels(t.Context(), query)
	if err != nil || len(got) != 4 || !reflect.DeepEqual(cursors, []string{"page-two"}) {
		t.Fatalf("models=%+v cursors=%v err=%v", got, cursors, err)
	}
	if got[0].ID != "select-this" || !reflect.DeepEqual(got[0].Efforts, []string{"future-effort"}) ||
		got[0].DefaultEffort == nil || *got[0].DefaultEffort != "future-effort" {
		t.Fatalf("engine values were changed: %+v", got[0])
	}
	for _, i := range []int{1, 3} {
		if got[i].Efforts != nil || got[i].DefaultEffort != nil {
			t.Fatalf("unknown values became known: %+v", got[i])
		}
	}
	if got[2].Efforts == nil || len(got[2].Efforts) != 0 {
		t.Fatalf("confirmed empty efforts lost: %+v", got[2])
	}
	if got[0].Hidden != nil || got[3].Hidden == nil || !*got[3].Hidden {
		t.Fatalf("hidden metadata lost: %+v", got)
	}
}

func TestModelsCodexIncompleteAndRepeatedPages(t *testing.T) {
	for _, tc := range []struct {
		page    string
		err     bool
		unknown bool
	}{
		{`{}`, false, true},
		{`{"data":null}`, false, true},
		{`{"data":[]}`, false, false},
		{`{"data":[{}]}`, true, true},
		{`{"data":[],"nextCursor":"same"}`, true, true},
	} {
		t.Run(tc.page, func(t *testing.T) {
			calls := 0
			got, err := readCodexModels(t.Context(), func(_ context.Context, _ string, _, result any) error {
				calls++
				if calls > 2 {
					t.Fatal("unbounded cursor loop")
				}
				return json.Unmarshal([]byte(tc.page), result)
			})
			if (err != nil) != tc.err || (got == nil) != tc.unknown {
				t.Fatalf("got=%+v err=%v", got, err)
			}
		})
	}
}

func TestModelsOpencodeVariants(t *testing.T) {
	got, err := decodeOpencodeModels([]byte(`{"data":[
		{"providerID":"custom","id":"alias","modelID":"upstream-id","variants":[{"id":"future-variant"}]},
		{"providerID":"custom","id":"empty","variants":[]},
		{"providerID":"custom","id":"unknown"},
		{"providerID":"custom","id":"null","variants":null},
		{"providerID":"custom","id":"bad-variant","variants":[{}]}
	]}`))
	if err != nil || len(got) != 5 || got[0].ID != "custom/alias" || !slices.Equal(got[0].Efforts, []string{"future-variant"}) {
		t.Fatalf("models=%+v err=%v", got, err)
	}
	if got[1].Efforts == nil || len(got[1].Efforts) != 0 {
		t.Fatalf("confirmed empty variants lost: %+v", got[1])
	}
	for i, model := range got {
		if model.DefaultEffort != nil || i >= 2 && model.Efforts != nil {
			t.Fatalf("guessed variant/default: %+v", model)
		}
	}
	for _, raw := range []string{`{}`, `{"data":null}`} {
		got, err = decodeOpencodeModels([]byte(raw))
		if got != nil || err != nil {
			t.Fatalf("%s: %+v %v", raw, got, err)
		}
	}
	got, err = decodeOpencodeModels([]byte(`{"data":[]}`))
	if got == nil || len(got) != 0 || err != nil {
		t.Fatalf("empty catalog: %+v %v", got, err)
	}
	if _, err = decodeOpencodeModels([]byte(`{"data":[{"id":"missing-provider"}]}`)); err == nil {
		t.Fatal("accepted an unusable model ID")
	}
}

func TestModelsStatusAndJSON(t *testing.T) {
	claude, err := lookupEngine("claude")
	if err != nil {
		t.Fatal(err)
	}
	unknown := queryEngineModels(t.Context(), claude, fields{"path": "/fixture", "login_status": "logged_out"}, config{})
	missing := queryEngineModels(t.Context(), claude, fields{"path": nil, "login_status": nil}, config{})
	if unknown.Status != "unsupported" || unknown.Models != nil || unknown.LoginStatus == nil || *unknown.LoginStatus != "logged_out" ||
		unknown.Installed == nil || !*unknown.Installed ||
		missing.Status != "not_installed" || missing.Models != nil || missing.LoginStatus != nil || missing.Installed == nil || *missing.Installed {
		t.Fatalf("unknown=%+v missing=%+v", unknown, missing)
	}
	b, err := json.Marshal(hostModels{Host: "fixture", Engines: map[string]engineModels{"claude": unknown, "missing": missing}})
	if err != nil || !bytes.Contains(b, []byte(`"models":null`)) || !bytes.Contains(b, []byte(`"login_status":null`)) {
		t.Fatalf("%s: %v", b, err)
	}
	b, err = json.Marshal(modelInfo{ID: "fixture"})
	if err != nil || string(b) != `{"id":"fixture","efforts":null,"default_effort":null}` {
		t.Fatalf("%s: %v", b, err)
	}
}

// These CLIs only answer metadata requests. Any thread/session/job/inference
// request fails the fixture, and each query leaves a detached scoped child for
// the production process owner to reclaim.
const modelsFixture = `
import http.server, json, os, socketserver, subprocess, sys, threading, time, urllib.request
engine, args = sys.argv[1], sys.argv[2:]
record = os.environ["CX_MODELS_RECORD"]
mode = os.environ.get("CX_MODELS_MODE", "")
with open(os.path.join(record, "calls"), "a") as f:
    f.write(json.dumps([engine] + args) + "\n")
def emit(value):
    print(json.dumps(value), flush=True)
def child(label):
    helper = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(300)"],
        start_new_session=True, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    with open(os.path.join(record, label + "-pids"), "w") as f:
        json.dump([os.getpid(), helper.pid], f)
    with open(os.path.join(record, label + "-scope"), "w") as f:
        f.write(os.environ["CXRUN_PROCESS_SCOPE"])
if args[:2] in (["login", "status"], ["auth", "status"], ["auth", "list"]):
    if mode == "login-fail":
        print("fixture temporary failure", file=sys.stderr)
        sys.exit(17)
    if engine == "opencode" and mode == "login-hang":
        child("login")
        open(os.path.join(record, "ready"), "w").close()
        time.sleep(300)
    emit({"loggedIn": True, "connections": [{"id": "fixture"}]})
    sys.exit(0)
label = engine if engine != "opencode" or args[0] == "serve" else "opencode-" + args[0]
child(label)
if engine == "opencode":
    assert os.environ["PWD"] != record
    password = os.environ["OPENCODE_SERVER_PASSWORD"]
    assert password and password not in args
    assert os.environ["OPENCODE_CONFIG_PROJECT_DISABLE"] == "1"
    assert os.environ["OPENCODE_DISABLE_PROJECT_CONFIG"] == "1"
    assert os.environ["OPENCODE_FILEWATCHER_DISABLE"] == "1"
    assert os.environ["OPENCODE_DISABLE_FILEWATCHER"] == "1"
    if args == ["serve", "--stdio", "--port", "0"]:
        with open(os.path.join(record, "server-env"), "w") as f:
            json.dump({k: os.environ.get(k) for k in ["OPENCODE_CONFIG_DIR", "OPENCODE_CONFIG_CONTENT",
                "OPENCODE_CONFIG", "OPENCODE_DB", "PWD"]}, f)
        if mode == "serve-hang":
            open(os.path.join(record, "ready"), "w").close()
            time.sleep(300)
        if mode == "serve-error":
            print("x" * 2000, file=sys.stderr)
            sys.stderr.write("fixture startup failure " + password[:10])
            sys.stderr.flush()
            time.sleep(.03)
            sys.stderr.write(password[10:] + "\n")
            sys.stderr.flush()
            sys.exit(3)
        class Handler(http.server.BaseHTTPRequestHandler):
            ready_at = None
            def log_message(self, *args):
                pass
            def do_GET(self):
                assert self.headers["Authorization"] == password
                assert self.path in ["/api/plugin", "/api/model"], self.path
                with open(os.path.join(record, "http"), "a") as f:
                    f.write(self.path + "\n")
                if self.path == "/api/plugin" and Handler.ready_at is None:
                    Handler.ready_at = time.monotonic() + .08
                ready = Handler.ready_at is not None and time.monotonic() >= Handler.ready_at
                data = []
                if ready:
                    data = [{"id": "fixture"}] if self.path == "/api/plugin" else [
                        {"providerID": "fixture", "id": "custom", "variants": [{"id": "new-effort"}]}]
                    if mode == "empty" and self.path == "/api/model":
                        data = []
                self.send_response(200)
                self.end_headers()
                self.wfile.write(json.dumps({"data": data}).encode())
        class Server(http.server.ThreadingHTTPServer):
            # HTTPServer.server_bind resolves the host name with getfqdn, which can
            # stall on reverse DNS (seen on macOS CI); the fixture only needs the port.
            def server_bind(self):
                socketserver.TCPServer.server_bind(self)
                self.server_name, self.server_port = "127.0.0.1", self.server_address[1]
        server = Server(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        emit({"url": "http://127.0.0.1:" + str(server.server_port)})
        sys.stdin.read()
        time.sleep(.1)
        open(os.path.join(record, "opencode-graceful"), "w").close()
        server.shutdown()
        sys.exit(0)
    assert args[1] == "--server" and args[2].startswith("http://127.0.0.1:")
    def get(path):
        req = urllib.request.Request(args[2] + path, headers={"Authorization": password})
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        return json.load(opener.open(req, timeout=3))
    if args[0] == "models":
        assert len(args) == 3
        # A fresh location is empty: only the models CLI activates and waits
        # for plugins, exactly as the engine's real CLI does.
        assert get("/api/model") == {"data": []}
        if mode == "hang":
            open(os.path.join(record, "ready"), "w").close()
            time.sleep(300)
        until = time.monotonic() + 3
        while not get("/api/plugin")["data"]:
            assert time.monotonic() < until
            time.sleep(.02)
        for model in get("/api/model")["data"]:
            print(model["providerID"] + "/" + model["id"], flush=True)
        sys.exit(0)
    assert args[0] == "api" and args[3:] == ["get", "/api/model"], args
    if mode == "api-fail":
        print("fixture metadata failure " + password, file=sys.stderr)
        sys.exit(3)
    result = get("/api/model")
    assert result["data"] or mode == "empty", "API was called before this server's location was ready"
    if mode == "api-empty":
        result = {"data": []}
    if mode == "api-extra":
        result["data"].append({"providerID": "fixture", "id": "extra", "variants": []})
    if mode == "api-replace":
        result["data"][0]["id"] = "different"
    if mode == "api-duplicate":
        result["data"].append(result["data"][0])
    if mode == "api-null":
        result = {"data": None}
    if mode == "api-malformed":
        print("invalid JSON")
        sys.exit(0)
    emit(result)
    sys.exit(0)
assert engine == "codex" and args == ["app-server", "--listen", "stdio://"], args
for line in sys.stdin:
    message = json.loads(line)
    method = message.get("method")
    with open(os.path.join(record, "rpc"), "a") as f:
        f.write(json.dumps(message) + "\n")
    if method == "initialize":
        emit({"id": message["id"], "result": {}})
    elif method == "initialized":
        continue
    elif method == "model/list":
        assert message["params"]["includeHidden"] is True
        if mode == "hang":
            open(os.path.join(record, "ready"), "w").close()
            time.sleep(300)
        if not message["params"].get("cursor"):
            emit({"method": "fixture/notification", "params": {}})
            emit({"id": "interactive", "method": "fixture/request", "params": {}})
            result = {"data": [{"id": "fixture-first", "supportedReasoningEfforts": [{"reasoningEffort": "new-effort"}], "defaultReasoningEffort": "new-effort"}], "nextCursor": "next"}
        else:
            assert message["params"]["cursor"] == "next"
            result = {"data": [{"id": "fixture-last", "hidden": True}], "nextCursor": None}
        emit({"id": message["id"], "result": result})
    elif method == "account/read":
        assert message["params"] == {"refreshToken": False}
        if mode == "account-hang":
            open(os.path.join(record, "ready"), "w").close()
            time.sleep(300)
        if mode == "account-error":
            print("fixture account unavailable", file=sys.stderr, flush=True)
            sys.exit(3)
        result = {} if mode == "account-unknown" else {"requiresOpenaiAuth": mode != "account-free"}
        emit({"id": message["id"], "result": result})
    elif method == "account/rateLimits/read":
        assert message["params"] == {}
        if mode == "limits-error":
            emit({"id": message["id"], "error": {"code": -32600, "message": "account unavailable " + os.environ["FIXTURE_TOKEN"]}})
        else:
            home = os.path.basename(os.environ["CODEX_HOME"])
            result = {"rateLimits": {"primary": {"usedPercent": 12}, "secondary": None, "limitId": home}}
            emit({"id": message["id"], "result": result})
    elif method is None:
        assert message["id"] == "interactive" and "error" in message
    else:
        raise AssertionError("unexpected inference/job operation: " + str(method))
time.sleep(.1)
for i in range(80):
    emit({"method": "fixture/final-notification", "params": {"n": i}})
open(os.path.join(record, "codex-graceful"), "w").close()
`

// modelRecordDump lists what the metadata fixtures recorded, so a failure shows how far
// each fixture process got.
func modelRecordDump(record string) string {
	var b strings.Builder
	entries, _ := os.ReadDir(record)
	for _, e := range entries {
		data, _ := os.ReadFile(filepath.Join(record, e.Name()))
		if len(data) > 2000 {
			data = data[len(data)-2000:]
		}
		_, _ = fmt.Fprintf(&b, "== %s\n%s\n", e.Name(), data)
	}
	return b.String()
}

func modelFixtures(t *testing.T) (controllerFixture, string) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("POSIX metadata CLI fixtures")
	}
	f := newControllerFixture(t)
	record := t.TempDir()
	t.Setenv("CX_MODELS_RECORD", record)
	t.Setenv("CX_MODELS_MODE", "")
	t.Setenv("PWD", record)
	t.Setenv("CODEX_HOME", filepath.Join(f.home, "codex-home"))
	t.Setenv("CLAUDE_CONFIG_DIR", filepath.Join(f.home, "claude-home"))
	t.Setenv("OPENCODE_DB", filepath.Join(f.home, "opencode.db"))
	script := filepath.Join(record, "fixture.py")
	if err := os.WriteFile(script, []byte(modelsFixture), 0600); err != nil {
		t.Fatal(err)
	}
	for _, engine := range engineNames() {
		wrapper := "#!/bin/sh\nexec " + shellQuote(pythonExe) + " " + shellQuote(script) + " " + shellQuote(engine) + " \"$@\"\n"
		if err := os.WriteFile(filepath.Join(f.home, engine), []byte(wrapper), 0700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Cleanup(func() {
		for _, label := range []string{"codex", "opencode", "opencode-models", "opencode-api", "login"} {
			if scope, err := os.ReadFile(filepath.Join(record, label+"-scope")); err == nil {
				if err = reapManagedProcesses(string(scope)); err != nil {
					t.Errorf("fixture process cleanup: %v", err)
				}
			}
		}
	})
	return f, record
}

func assertModelProcessesReaped(t *testing.T, record, label string) {
	t.Helper()
	var pids []int
	if err := readJSON(filepath.Join(record, label+"-pids"), &pids); err != nil {
		t.Fatal(err)
	}
	for _, pid := range pids {
		if start := processStart(pid); start != 0 {
			t.Errorf("%s query returned before reaping PID %d", label, pid)
		}
	}
}

func TestModelsCodexProtocolLifecycle(t *testing.T) {
	_, record := modelFixtures(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	models, err := codexModels(ctx, config{Dir: t.TempDir()})
	if err != nil || len(models) != 2 || models[0].ID != "fixture-first" || models[1].ID != "fixture-last" {
		t.Fatalf("models=%+v error=%v", models, err)
	}
	assertModelProcessesReaped(t, record, "codex")
	if _, err = os.Stat(filepath.Join(record, "codex-graceful")); err != nil {
		t.Fatalf("app-server was killed before EOF cleanup: %v", err)
	}
	rpc, err := os.ReadFile(filepath.Join(record, "rpc"))
	if err != nil || !bytes.Contains(rpc, []byte(`"interactive"`)) || !bytes.Contains(rpc, []byte(`"error"`)) {
		t.Fatalf("server request not rejected: %s: %v", rpc, err)
	}
}

func TestModelsCancellationReapsProcesses(t *testing.T) {
	for _, engine := range []string{"codex", "opencode", "serve", "login"} {
		t.Run(engine, func(t *testing.T) {
			_, record := modelFixtures(t)
			mode := "hang"
			switch engine {
			case "login":
				mode = "login-hang"
			case "serve":
				mode = "serve-hang"
			}
			t.Setenv("CX_MODELS_MODE", mode)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			canceled := make(chan error, 1)
			go func() {
				err := awaitFixtureFile(ctx, filepath.Join(record, "ready"))
				cancel()
				canceled <- err
			}()
			var err error
			c := config{Dir: t.TempDir()}
			switch engine {
			case "codex":
				_, err = codexModels(ctx, c)
			case "opencode", "serve":
				_, err = opencodeModels(ctx, c)
			case "login":
				e, lookupErr := lookupEngine("opencode")
				if lookupErr != nil {
					t.Fatal(lookupErr)
				}
				if got := e.probeLogin(ctx, nil); got != nil {
					t.Fatalf("canceled login classified as %v", got)
				}
				err = ctx.Err()
			}
			if readyErr := <-canceled; readyErr != nil {
				t.Fatalf("fixture never entered query: %v", readyErr)
			}
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("cancellation lost: %v", err)
			}
			label := engine
			switch engine {
			case "opencode":
				label = "opencode-models"
			case "serve":
				label = "opencode"
			}
			assertModelProcessesReaped(t, record, label)
			if engine == "opencode" {
				assertModelProcessesReaped(t, record, "opencode")
			}
		})
	}
}

func TestModelsCLIHostRouting(t *testing.T) {
	f, record := modelFixtures(t)
	out := cliOutput(t, 0, nil, f.cx, "models", "local", "--json")
	var got hostModels
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatal(err)
	}
	if got.Host != "local" || got.ConfigMode != "global" || got.Profile != "" ||
		len(got.Engines) != len(engines) || got.Engines["claude"].Status != "unsupported" ||
		got.Engines["claude"].Models != nil || len(got.Engines["codex"].Models) != 2 {
		t.Fatalf("bad host response: %s", out)
	}
	opencode := got.Engines["opencode"]
	if opencode.Status != "available" || len(opencode.Models) != 1 || opencode.Models[0].ID != "fixture/custom" ||
		!slices.Equal(opencode.Models[0].Efforts, []string{"new-effort"}) {
		t.Fatalf("OpenCode API not used: %s\n%s", out, modelRecordDump(record))
	}
	for _, engine := range []string{"codex", "opencode", "opencode-models", "opencode-api"} {
		assertModelProcessesReaped(t, record, engine)
	}
	out = cliOutput(t, 0, nil, f.cx, "models", "--engine", "claude", "local", "--json")
	got = hostModels{}
	if err := json.Unmarshal(out, &got); err != nil || len(got.Engines) != 1 || got.Engines["claude"].LoginStatus == nil {
		t.Fatalf("engine selection: %s: %v", out, err)
	}
	out = cliOutput(t, 0, nil, f.cx, "models", "local", "--engine", "claude")
	if !bytes.Contains(out, []byte("MODEL")) || !bytes.Contains(out, []byte("unknown")) {
		t.Fatalf("text output: %s", out)
	}
	for _, args := range [][]string{
		{"models"}, {"models", "local", "extra"}, {"models", "local", "--engine", "missing"},
		{"models", "local:p/job"}, {"models", "local", "--params", "{}"},
		{"models", "local", "--sandbox", "invalid"},
	} {
		cliOutput(t, 2, nil, f.cx, args...)
	}
	cliOutput(t, 1, nil, f.cx, "node", "models", "--job", "p/job")
	cliOutput(t, 1, nil, f.cx, "node", "control-action", "models", "p/job")
	if isThinControl("models") || aliases["models"] != "" || commandNeeds["models"] != nil {
		t.Fatal("old job models route remains")
	}
	out = cliOutput(t, 0, nil, f.cx, "models", "--help")
	if bytes.Contains(out, []byte("JOB")) || bytes.Contains(out, []byte("default codex")) || !bytes.Contains(out, []byte("HOST")) {
		t.Fatalf("old help: %s", out)
	}
}

func TestHostAccountLimitsCLI(t *testing.T) {
	f, record := modelFixtures(t)
	root := os.Getenv("CXRUN_STATE")
	writeCredentialFixture(t, filepath.Join(root, "host.json"), `{
		"default_profile":"first",
		"profiles":{"first":{"engine_homes":{"codex":"first-home"}},
			"second":{"engine_homes":{"codex":"second-home"},"env_file":"second.env"}}
	}`, 0600)
	const token = "fixture-account-secret"
	writeCredentialFixture(t, filepath.Join(root, "second.env"), "CODEX_HOME=overridden\nFIXTURE_TOKEN="+token+"\n", 0600)
	for _, profile := range []string{"first", "second"} {
		args := []string{"limits", "local"}
		if profile == "second" {
			args = append(args, "--profile", profile)
		}
		out := cliOutput(t, 0, nil, f.cx, args...)
		var result hostLimits
		if err := json.Unmarshal(out, &result); err != nil || result.Host != "local" || result.Profile != profile ||
			!bytes.Contains(result.Result["rateLimits"], []byte(`"limitId":"`+profile+`-home"`)) ||
			!bytes.Contains(result.Result["rateLimits"], []byte(`"secondary":null`)) {
			t.Fatalf("wrong account limits for %s: %s (%v)", profile, out, err)
		}
		assertModelProcessesReaped(t, record, "codex")
	}
	t.Setenv("CX_MODELS_MODE", "limits-error")
	out, diag := cliStreams(t, 1, nil, f.cx, "limits", "local", "--profile", "second")
	if len(out) != 0 || strings.Contains(diag, token) || !strings.Contains(diag, "account unavailable "+hiddenValue) {
		t.Fatalf("unexpected account failure: %q %q", out, diag)
	}
	assertModelProcessesReaped(t, record, "codex")
	_, diag = cliStreams(t, 1, nil, f.cx, "limits", "local", "--profile", "missing")
	if !strings.Contains(diag, "unknown profile") {
		t.Fatalf("unexpected profile diagnostic: %q", diag)
	}
	cliOutput(t, 2, nil, f.cx, "limits", "local", "--op-id", "job-only")
	_, diag = cliStreams(t, 2, nil, f.cx, "limits", "local:p/local", "--profile", "first")
	if !strings.Contains(diag, "--profile requires a configured HOST") {
		t.Fatalf("qualified job was treated as a host: %s", diag)
	}
	if err := scanJobs(t.Context(), root, "", "", func(s status) (bool, error) {
		return true, fmt.Errorf("unexpected job %s/%s", s.Project, s.Job)
	}); err != nil {
		t.Fatal(err)
	}
}

func TestLimitsJobRPCAndHelp(t *testing.T) {
	f := newControllerFixture(t)
	h := newRuns(t, "silent")
	const job = "p/work"
	h.start(job)
	h.await(job, func(s status) bool { return s.Turn == "first" })
	params := filepath.Join(f.home, "params.json")
	writeCredentialFixture(t, params, `{"meter":"fixture"}`, 0600)
	for _, address := range []string{"work", "local:p/work"} {
		out := cliOutput(t, 0, nil, f.cx, "limits", address, "--op-id", "read-meter", "--params", "@"+params)
		var r rpcReceipt
		if err := json.Unmarshal(out, &r); err != nil || r.Op != "read-meter" ||
			!bytes.Contains(r.Result, []byte(`"meter":"fixture"`)) {
			t.Fatalf("job RPC or receipt changed: %s (%v)", out, err)
		}
	}
	if err := h.ctl("close", job); err != nil {
		t.Fatal(err)
	}
	help := string(cliOutput(t, 0, nil, f.cx, "limits", "--help"))
	for _, flag := range []string{"HOST", "JOB", "-profile", "-op-id", "-params"} {
		if !strings.Contains(help, flag) {
			t.Fatalf("help missing %s: %s", flag, help)
		}
	}
}

func TestModelsControllerCancellationReapsNodeChildren(t *testing.T) {
	_, record := modelFixtures(t)
	t.Setenv("CX_MODELS_MODE", "hang")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	canceled := make(chan error, 1)
	go func() {
		err := awaitFixtureFile(ctx, filepath.Join(record, "ready"))
		cancel()
		canceled <- err
	}()
	hs, err := loadEndpoints()
	if err != nil {
		t.Fatal(err)
	}
	err = ctlModels(ctx, hs, ctlOptions{pos: []string{"local"}, engine: "opencode", json: true})
	if readyErr := <-canceled; readyErr != nil {
		t.Fatalf("node never reached the query: %v\n%s", readyErr, modelRecordDump(record))
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("controller cancellation lost: %v", err)
	}
	assertModelProcessesReaped(t, record, "opencode-models")
}

func TestModelsOpencodeUnsettledMetadata(t *testing.T) {
	for _, mode := range []string{"api-empty", "api-extra", "api-replace", "api-duplicate", "api-null", "api-fail", "api-malformed"} {
		t.Run(mode, func(t *testing.T) {
			_, record := modelFixtures(t)
			t.Setenv("CX_MODELS_MODE", mode)
			e, err := lookupEngine("opencode")
			if err != nil {
				t.Fatal(err)
			}
			got := queryEngineModels(t.Context(), e, fields{"path": "/fixture"}, config{Dir: filepath.Join(t.TempDir(), "query")})
			if got.Status != "available" || got.Error == "" || len(got.Models) != 1 || got.Models[0].ID != "fixture/custom" || got.Models[0].Efforts != nil {
				t.Fatalf("CLI IDs lost or variants guessed: %+v", got)
			}
			if mode == "api-fail" && !strings.Contains(got.Error, "fixture metadata failure "+hiddenValue) {
				t.Fatalf("client password not filtered: %+v", got)
			}
			assertModelProcessesReaped(t, record, "opencode-models")
			assertModelProcessesReaped(t, record, "opencode")
			assertModelProcessesReaped(t, record, "opencode-api")
			if _, err := os.Stat(filepath.Join(record, "opencode-graceful")); err != nil {
				t.Fatalf("server did not flush on EOF: %v", err)
			}
		})
	}
}

func TestModelsOpencodeReadySnapshotAndGracefulExit(t *testing.T) {
	for _, mode := range []string{"", "empty"} {
		t.Run("catalog-"+mode, func(t *testing.T) {
			_, record := modelFixtures(t)
			t.Setenv("CX_MODELS_MODE", mode)
			models, err := opencodeModels(t.Context(), config{Dir: t.TempDir()})
			if err != nil || models == nil {
				t.Fatalf("catalog=%+v err=%v", models, err)
			}
			if mode == "empty" && len(models) != 0 || mode == "" &&
				(len(models) != 1 || !slices.Equal(models[0].Efforts, []string{"new-effort"})) {
				t.Fatalf("wrong ready snapshot: %+v", models)
			}
			if _, err = os.Stat(filepath.Join(record, "opencode-graceful")); err != nil {
				t.Fatalf("serve was killed before its EOF flush: %v", err)
			}
			calls, err := os.ReadFile(filepath.Join(record, "calls"))
			if err != nil || bytes.Count(calls, []byte(`"serve"`)) != 1 || bytes.Contains(calls, []byte("--standalone")) {
				t.Fatalf("expected one shared private server: %s %v", calls, err)
			}
			for _, label := range []string{"opencode", "opencode-models", "opencode-api"} {
				assertModelProcessesReaped(t, record, label)
			}
		})
	}
}

func TestModelsServerErrorHasFilteredStderrTail(t *testing.T) {
	_, record := modelFixtures(t)
	t.Setenv("CX_MODELS_MODE", "serve-error")
	models, err := opencodeModels(t.Context(), config{Dir: t.TempDir()})
	if models != nil || err == nil || !strings.Contains(err.Error(), "fixture startup failure "+hiddenValue) ||
		len(err.Error()) > 1000 {
		t.Fatalf("missing bounded, filtered server diagnostics: %+v %v", models, err)
	}
	assertModelProcessesReaped(t, record, "opencode")
}

func TestCodexAuthenticationRequiredMetadata(t *testing.T) {
	for _, mode := range []string{"account-required", "account-free", "account-unknown", "account-error", "account-hang"} {
		t.Run(mode, func(t *testing.T) {
			_, record := modelFixtures(t)
			t.Setenv("CX_MODELS_MODE", mode)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			var ready chan error
			if mode == "account-hang" {
				ready = make(chan error, 1)
				go func() {
					err := awaitFixtureFile(ctx, filepath.Join(record, "ready"))
					cancel()
					ready <- err
				}()
			}
			required, err := codexAuthenticationRequired(ctx, []string{"CODEX_HOME=" + t.TempDir()})
			switch mode {
			case "account-hang":
				if readyErr := <-ready; readyErr != nil {
					t.Fatal(readyErr)
				}
				if required != nil || !errors.Is(err, context.Canceled) {
					t.Fatalf("cancellation lost: %v %v", required, err)
				}
			case "account-error":
				if required != nil || err == nil || !strings.Contains(err.Error(), "fixture account unavailable") {
					t.Fatalf("query failure classified as auth required: %v %v", required, err)
				}
			case "account-unknown":
				if required != nil || err != nil {
					t.Fatalf("missing field classified as known: %v %v", required, err)
				}
			default:
				if required == nil || *required != (mode == "account-required") || err != nil {
					t.Fatalf("provider authentication requirement: %v %v", required, err)
				}
			}
			assertModelProcessesReaped(t, record, "codex")
			rpc, readErr := os.ReadFile(filepath.Join(record, "rpc"))
			if readErr != nil || !bytes.Contains(rpc, []byte(`"account/read"`)) ||
				bytes.Contains(rpc, []byte(`"model/list"`)) {
				t.Fatalf("wrong observation path: %s %v", rpc, readErr)
			}
			if err == nil {
				if _, statErr := os.Stat(filepath.Join(record, "codex-graceful")); statErr != nil {
					t.Fatalf("account query skipped EOF cleanup: %v", statErr)
				}
			}
		})
	}
}

func TestModelsCLIProfileIsolationAndStableLocation(t *testing.T) {
	f, record := modelFixtures(t)
	root := os.Getenv("CXRUN_STATE")
	writeCredentialFixture(t, filepath.Join(root, "host.json"), `{
		"default_profile":"first",
		"profiles":{"first":{"engine_homes":{"opencode":"first.db"}},
			"second":{"engine_homes":{"opencode":"second.db"},"env_file":"second.env"}}
	}`, 0600)
	writeCredentialFixture(t, filepath.Join(root, "second.env"), "OPENCODE_DB=must-be-overridden\n", 0600)
	global := t.TempDir()
	t.Setenv("OPENCODE_CONFIG_DIR", global)
	t.Setenv("OPENCODE_CONFIG", "account-global.json")
	t.Setenv("OPENCODE_CONFIG_CONTENT", `{"providers":{"inherited":{}}}`)
	hs, err := loadEndpoints()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		profile, sandbox, wantProfile, wantMode string
	}{
		{"", "", "first", "global"},
		{"", "read-only", "first", "isolated"},
		{"second", defaultSandbox, "second", "global"},
		{"second", dangerFullAccess, "second", "global"},
	} {
		args := []string{"models", "local", "--engine", "opencode", "--json"}
		if tc.profile != "" {
			args = append(args, "--profile", tc.profile)
		}
		if tc.sandbox != "" {
			args = append(args, "--sandbox", tc.sandbox)
		}
		out := cliOutput(t, 0, nil, f.cx, args...)
		var result hostModels
		if err = json.Unmarshal(out, &result); err != nil || result.Profile != tc.wantProfile ||
			result.ConfigMode != tc.wantMode || len(result.Engines) != 1 || result.Engines["opencode"].Status != "available" {
			t.Fatalf("actual profile/mode missing: %s %v\n%s", out, err, modelRecordDump(record))
		}
		observation := loadHostObservation(hs["local"], "local")
		if observation.DefaultProfile == nil || observation.DefaultProfile.Name != "first" {
			t.Fatalf("explicit profile changed the default observation: %+v", observation.DefaultProfile)
		}
		if catalog, ok := observation.Models[observationKey(tc.wantProfile, tc.wantMode, "opencode")]; !ok || catalog.Data.Status != "available" {
			t.Fatalf("catalog was not cached under its actual profile/mode: %+v", observation.Models)
		}
		var env map[string]*string
		if err = readJSON(filepath.Join(record, "server-env"), &env); err != nil {
			t.Fatal(err)
		}
		if env["OPENCODE_DB"] == nil || *env["OPENCODE_DB"] != filepath.Join(root, tc.wantProfile+".db") ||
			env["OPENCODE_CONFIG_CONTENT"] != nil {
			t.Fatalf("account configuration differs from job: %#v", env)
		}
		wantDir := filepath.Join(root, "tmp", "models", snapSum([]byte(tc.wantProfile)), tc.wantMode, "opencode")
		if env["PWD"] == nil || *env["PWD"] != wantDir {
			t.Fatalf("unstable location: %#v (want %s)", env, wantDir)
		}
		if tc.wantMode == "global" {
			if env["OPENCODE_CONFIG_DIR"] == nil || *env["OPENCODE_CONFIG_DIR"] != global ||
				env["OPENCODE_CONFIG"] == nil || *env["OPENCODE_CONFIG"] != "account-global.json" {
				t.Fatalf("full-access query lost global config: %#v", env)
			}
		} else {
			if env["OPENCODE_CONFIG"] != nil || env["OPENCODE_CONFIG_DIR"] == nil ||
				*env["OPENCODE_CONFIG_DIR"] != filepath.Join(wantDir, "opencode") {
				t.Fatalf("query loaded global config in isolated mode: %#v", env)
			}
		}
	}
	calls, err := os.ReadFile(filepath.Join(record, "calls"))
	if err != nil || bytes.Contains(calls, []byte(`"codex"`)) || bytes.Contains(calls, []byte(`"claude"`)) {
		t.Fatalf("selected engine query probed unrelated engines: %s %v", calls, err)
	}
	// The node's default changes while the old selection is still fresh.
	writeCredentialFixture(t, filepath.Join(root, "host.json"), `{
		"default_profile":"second","profiles":{"first":{},"second":{}}
	}`, 0600)
	out := cliOutput(t, 0, nil, f.cx, "models", "local", "--engine", "claude", "--json")
	var changed hostModels
	if err := json.Unmarshal(out, &changed); err != nil || changed.Profile != "second" {
		t.Fatalf("new default was not observed: %s %v", out, err)
	}
	cliOutput(t, 0, nil, f.cx, "models", "local", "--engine", "claude", "--profile", "first", "--json")
	if got := loadHostObservation(hs["local"], "local").DefaultProfile; got == nil || got.Name != "second" {
		t.Fatalf("default selection was stale or overwritten by an explicit query: %+v", got)
	}
}

func TestModelsQueryDirectoryLeaseAndSafety(t *testing.T) {
	root := t.TempDir()
	dir, lease, err := modelQueryDirectory(t.Context(), root, "../../profile", "isolated")
	if err != nil {
		t.Fatal(err)
	}
	defer closeBestEffort(lease)
	want := filepath.Join(root, "tmp", "models", snapSum([]byte("../../profile")), "isolated")
	if dir != want {
		t.Fatalf("profile escaped stable private root: %s", dir)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 80*time.Millisecond)
	defer cancel()
	_, contender, err := modelQueryDirectory(ctx, root, "../../profile", "isolated")
	if contender != nil {
		closeBestEffort(contender)
		t.Fatal("concurrent query entered the same directory")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("lease was not bounded by observation: %v", err)
	}
	closeBestEffort(lease)
	again, next, err := modelQueryDirectory(t.Context(), root, "../../profile", "isolated")
	if err != nil || again != dir {
		t.Fatalf("directory not reusable after cleanup: %s %v", again, err)
	}
	closeBestEffort(next)
	other, independent, err := modelQueryDirectory(t.Context(), root, "../../profile", "global")
	if err != nil || other == dir {
		t.Fatalf("configuration modes share location: %s %v", other, err)
	}
	closeBestEffort(independent)

	if runtime.GOOS == "windows" {
		return // Unix permissions/symlinks; Windows reparse checks use cacheDirectory.
	}
	for _, attack := range []string{"symlink", "public", "lock-symlink"} {
		t.Run(attack, func(t *testing.T) {
			root := t.TempDir()
			switch attack {
			case "symlink":
				if err := os.Symlink(t.TempDir(), filepath.Join(root, "tmp")); err != nil {
					t.Fatal(err)
				}
			case "public":
				if err := os.Mkdir(filepath.Join(root, "tmp"), 0777); err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(filepath.Join(root, "tmp"), 0777); err != nil {
					t.Fatal(err)
				}
			default:
				dir, lease, err := modelQueryDirectory(t.Context(), root, "", "isolated")
				if err != nil {
					t.Fatal(err)
				}
				closeBestEffort(lease)
				lock := filepath.Join(dir, ".query.lock")
				if err := os.Remove(lock); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(filepath.Join(t.TempDir(), "outside"), lock); err != nil {
					t.Fatal(err)
				}
			}
			_, lease, err := modelQueryDirectory(t.Context(), root, "", "isolated")
			closeBestEffort(lease)
			if err == nil {
				t.Fatal("accepted an unsafe model query path")
			}
		})
	}
}

func TestModelsFailedLoginIsUnknown(t *testing.T) {
	_, _ = modelFixtures(t)
	t.Setenv("CX_MODELS_MODE", "login-fail")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	facts := engineFacts(ctx, nil, false)
	for name, raw := range facts {
		if raw.(fields)["login_status"] != nil {
			t.Fatalf("%s failed probe became a logout: %+v", name, raw)
		}
	}
	out, err := exec.CommandContext(ctx, "/bin/sh", "-c", engineDoctorSh()).Output()
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(strings.TrimSuffix(string(out), "\n"), "\n") {
		columns := strings.Split(line, "\t")
		if len(columns) != 4 || columns[3] != "" {
			t.Fatalf("preinstall shell failed probe became known: %q", line)
		}
	}
	ps := engineDoctorPS()
	if strings.Contains(ps, "else{$s='logged_out'}") || !strings.Contains(ps, "elseif($rc -eq 0){$s='logged_out'}") {
		t.Fatalf("PowerShell must retain null for nonzero failures: %s", ps)
	}
}

func TestModelsCLINotInstalled(t *testing.T) {
	f, _ := modelFixtures(t)
	for _, name := range engineNames() {
		if err := os.Remove(filepath.Join(f.home, name)); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", f.home)
	out := cliOutput(t, 0, nil, f.cx, "models", "local", "--json")
	var got hostModels
	if err := json.Unmarshal(out, &got); err != nil || len(got.Engines) != len(engines) {
		t.Fatalf("%s: %v", out, err)
	}
	for name, engine := range got.Engines {
		if engine.Status != "not_installed" || engine.Models != nil || engine.LoginStatus != nil {
			t.Fatalf("%s: %+v", name, engine)
		}
	}
}

func TestModelsTextUnknownAndEmpty(t *testing.T) {
	var out bytes.Buffer
	result := hostModels{Host: "fixture", Engines: map[string]engineModels{
		"unknown": {Status: "unknown"},
		"empty":   {Status: "available", Models: []modelInfo{}},
		"known":   {Status: "available", Models: []modelInfo{{ID: "custom", Efforts: []string{}}}},
	}}
	if err := printModels(&out, result); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"unknown", "[]", "custom", "fixture"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("missing %s: %s", want, &out)
		}
	}
	if err := printModels(modelOutputFailure{}, result); err == nil {
		t.Fatal("lost output failure")
	}
}

type modelOutputFailure struct{}

func (modelOutputFailure) Write([]byte) (int, error) {
	return 0, errors.New("fixture output closed")
}
