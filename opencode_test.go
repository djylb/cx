package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"testing"
)

// Recorded from `opencode run --format json` (v2.4.2) with identifiers shortened.
const opencodeTranscript = `{"type":"step_start","timestamp":1,"sessionID":"ses_a","part":{"id":"prt_1","sessionID":"ses_a","messageID":"msg_1","type":"step-start","snapshot":"x"}}
{"type":"tool_use","timestamp":2,"sessionID":"ses_a","part":{"partID":"prt_2","sessionID":"ses_a","messageID":"msg_1","type":"tool","id":"toolu_1","tool":"read","state":{"status":"completed","input":{"path":"hello.txt"},"output":"1: banana42","title":"read"}}}
{"type":"tool_use","timestamp":3,"sessionID":"ses_a","part":{"partID":"prt_3","sessionID":"ses_a","messageID":"msg_1","type":"tool","id":"toolu_2","tool":"write","state":{"status":"error","input":{"path":"/tmp/x","content":"y"},"error":"Permission denied: external_directory"}}}
{"type":"step_finish","timestamp":4,"sessionID":"ses_a","part":{"id":"prt_4","sessionID":"ses_a","messageID":"msg_1","type":"step-finish","reason":"tool-calls","cost":0.0018834,"tokens":{"input":4,"output":49,"reasoning":0,"cache":{"read":0,"write":14868}}}}
{"type":"step_start","timestamp":5,"sessionID":"ses_a","part":{"id":"prt_5","sessionID":"ses_a","messageID":"msg_2","type":"step-start"}}
{"type":"text","timestamp":6,"sessionID":"ses_a","part":{"id":"prt_6","sessionID":"ses_a","messageID":"msg_2","type":"text","text":"banana42","time":{"start":1,"end":2}}}
{"type":"step_finish","timestamp":7,"sessionID":"ses_a","part":{"id":"prt_7","sessionID":"ses_a","messageID":"msg_2","type":"step-finish","reason":"stop","cost":0.000161005,"tokens":{"input":2,"output":5,"reasoning":3,"cache":{"read":14868,"write":77}}}}
`

func decodeOpencode(t *testing.T, transcript string) []opencodeEvent {
	t.Helper()
	var events []opencodeEvent
	err := decodeTurnOutput(strings.NewReader(transcript), func(f turnFrame[opencodeEvent]) bool {
		events = append(events, f.event)
		return true
	})
	if err != nil && err.Error() != "EOF" {
		t.Fatal(err)
	}
	return events
}

func TestOpencodeEventDecoding(t *testing.T) {
	events := decodeOpencode(t, opencodeTranscript)
	if len(events) != 7 || events[1].Part.Tool != "read" || events[1].Part.State.Status != "completed" ||
		events[2].Part.State.Status != "error" || events[5].Part.Text != "banana42" || events[5].Part.MessageID != "msg_2" {
		t.Fatalf("%+v", events)
	}
	var turns opencodeTurns
	for _, e := range events {
		if (&opencodeTurns{}).session(e) != "ses_a" {
			t.Fatal("session", e)
		}
		if e.Type == "step_finish" {
			if err := turns.event(&runner{}, e); err != nil {
				t.Fatal(err)
			}
		}
	}
	turns.text = "banana42"
	// Without a session to total, the streamed steps give a partial count.
	o := turns.outcome(&runner{}, nil)
	u := o.usage
	if o.failed || o.text != "banana42" || o.total != nil || u == nil || u.CostUSD == nil || !u.Partial {
		t.Fatalf("%+v", o)
	}
	// Fresh input includes cache writes; cached input is cache reads; output includes reasoning.
	if u.InputTokens != 4+14868+2+14868+77 || u.CachedInputTokens != 14868 || u.OutputTokens != 49+5+3 ||
		u.TotalTokens != u.InputTokens+u.OutputTokens || *u.CostUSD < 0.0020 || *u.CostUSD > 0.0021 {
		t.Fatalf("%+v cost %v", u, *u.CostUSD)
	}
	raw, err := addUsage(nil, *u)
	if err != nil {
		t.Fatal(err)
	}
	summary := readUsage(raw)
	if summary == nil || summary.Total.Cost == nil || !summary.Total.Partial || !summary.Turn.Partial {
		t.Fatal(string(raw))
	}
	row := fields{}
	if usage(row, raw); row["cost_usd"] == nil || *row["fresh_input_tokens"].(*int64) != u.InputTokens-u.CachedInputTokens {
		t.Fatal(row)
	}

	failed := decodeOpencode(t, `{"type":"error","timestamp":1,"sessionID":"ses_b","error":{"type":"provider.no-route","message":"Model unavailable: anthropic/no-such-model"}}`)
	turns.reset()
	if err = turns.event(&runner{}, failed[0]); err != nil {
		t.Fatal(err)
	}
	if o = turns.outcome(&runner{}, nil); !o.failed || o.text != "Model unavailable: anthropic/no-such-model" || o.usage != nil || o.rateLimited {
		t.Fatalf("%+v", o)
	}
	limited := decodeOpencode(t, `{"type":"error","error":{"type":"provider.rate-limit","message":"slow down"}}`)
	turns.reset()
	_ = turns.event(&runner{}, limited[0])
	if o = turns.outcome(&runner{}, nil); !o.failed || !o.rateLimited {
		t.Fatalf("%+v", o)
	}
	turns.reset()
	if o = turns.outcome(&runner{}, nil); !o.failed || o.text != "" {
		t.Fatalf("a turn without a finished step must fail: %+v", o)
	}
}

func TestEngineUsageTotals(t *testing.T) {
	cost := func(v float64) *float64 { return &v }
	first, err := setUsage(nil, tokenCounts{TotalTokens: 30, InputTokens: 20, CachedInputTokens: 5, OutputTokens: 10, CostUSD: cost(1.5)})
	if err != nil {
		t.Fatal(err)
	}
	second, err := setUsage(first, tokenCounts{TotalTokens: 45, InputTokens: 30, CachedInputTokens: 9, OutputTokens: 15, CostUSD: cost(2)})
	if err != nil {
		t.Fatal(err)
	}
	var u struct{ Total, Last tokenCounts }
	if err = json.Unmarshal(second, &u); err != nil || u.Total.TotalTokens != 45 || u.Last.TotalTokens != 15 ||
		u.Last.InputTokens != 10 || u.Last.CachedInputTokens != 4 || *u.Last.CostUSD != 0.5 || *u.Total.CostUSD != 2 || u.Total.Partial {
		t.Fatalf("%s %v", second, err)
	}
	partial, err := addUsage(second, tokenCounts{TotalTokens: 1, Partial: true})
	if err != nil {
		t.Fatal(err)
	}
	// A later authoritative total replaces the partial one.
	restored, err := setUsage(partial, tokenCounts{TotalTokens: 50, CostUSD: cost(3)})
	if err != nil {
		t.Fatal(err)
	}
	if before, after := readUsage(partial), readUsage(restored); before == nil || after == nil || !before.Total.Partial || after.Total.Partial || after.Turn.Total == nil || *after.Turn.Total != 4 {
		t.Fatalf("%s %s", partial, restored)
	}
}

func TestOpencodeReadPaths(t *testing.T) {
	for _, tc := range []struct {
		tool, input, want, source, cwd string
	}{
		{"read", `{"path":"hello.txt"}`, "hello.txt", "structured", ""},
		{"grep", `{"pattern":"x","path":"src"}`, "src", "structured", ""},
		{"shell", `{"command":"cat a.txt","workdir":"sub"}`, "a.txt", "parsed", "sub"},
		{"write", `{"path":"a.txt"}`, "", "", ""},
	} {
		read, cwd := opencodeReadPaths(tc.tool, json.RawMessage(tc.input))
		if tc.tool == "shell" && runtime.GOOS == "windows" {
			continue
		}
		if strings.Join(read.paths, ",") != tc.want || read.source != tc.source || cwd != tc.cwd {
			t.Fatalf("%s: %+v %q", tc.tool, read, cwd)
		}
	}
}

func TestOpencodeArgsAndConfig(t *testing.T) {
	c := config{Engine: "opencode", Model: "anthropic/claude-haiku-5-5", Effort: "low", Sandbox: "read-only", ForkThread: "ses_src"}
	args := c.opencodeArgs("", "cx p/job", []string{"/i.png"})
	joined := strings.Join(args, " ")
	if !strings.HasPrefix(joined, "run --standalone --format json --auto --title") || flagValue(args, "--title") != "cx p/job" ||
		flagValue(args, "--model") != "anthropic/claude-haiku-5-5#low" || flagValue(args, "--file") != "/i.png" ||
		slices.Contains(args, "--session") || slices.Contains(args, "--fork") {
		t.Fatal(args)
	}
	if args = c.opencodeArgs("ses_a", "t", nil); flagValue(args, "--session") != "ses_a" || slices.Contains(args, "--fork") || slices.Contains(args, "--title") {
		t.Fatal(args)
	}

	type rule struct{ Action, Resource, Effect string }
	type cfg struct {
		Permissions []rule
		Policies    []rule
		MCP         struct {
			Servers map[string]struct {
				Type    string
				Command []string
				Timeout struct{ Execution int64 }
			}
		}
		Automations, Snapshots bool
	}
	decode := func(c config, roots []string, tools []string) cfg {
		t.Helper()
		raw, err := c.opencodeConfig("anthropic", roots, tools)
		if err != nil {
			t.Fatal(err)
		}
		var out cfg
		if err = json.Unmarshal([]byte(raw), &out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	// match follows OpenCode's wildcard rule: "*" matches any run of characters.
	match := func(pattern, value string) bool {
		parts := strings.Split(pattern, "*")
		for i := range parts {
			parts[i] = regexp.QuoteMeta(parts[i])
		}
		return regexp.MustCompile("^" + strings.Join(parts, ".*") + "$").MatchString(value)
	}
	// permission evaluates permission rules like OpenCode: the last matching rule wins.
	permission := func(rules []rule, action, resource string) string {
		result := "allow"
		for _, r := range rules {
			if match(r.Action, action) && match(r.Resource, resource) {
				result = r.Effect
			}
		}
		return result
	}
	// policy evaluates a policy action; tool.use matches ACTION:RESOURCE.
	policy := func(rules []rule, action, value string) string {
		result := "allow"
		for _, r := range rules {
			if r.Action == action && match(r.Resource, value) {
				result = r.Effect
			}
		}
		return result
	}
	effective := func(c cfg, action, resource string) string {
		if permission(c.Permissions, action, resource) == "deny" || policy(c.Policies, "tool.use", action+":"+resource) == "deny" {
			return "deny"
		}
		return "allow"
	}
	readOnly := decode(config{Sandbox: "read-only"}, nil, nil)
	for action, want := range map[string]string{"read": "allow", "grep": "allow", "glob": "allow", "subagent": "allow", "edit": "deny",
		"shell": "deny", "webfetch": "deny", "websearch": "deny", "execute": "deny", "opencode_worktree_create": "deny",
		"generate_image": "deny", "evil_write": "deny", "question": "deny", "external_directory": "deny"} {
		if got := effective(readOnly, action, "x"); got != want {
			t.Errorf("read-only %s = %s", action, got)
		}
	}
	if policy(readOnly.Policies, "mcp.use", "evil") != "deny" || policy(readOnly.Policies, "provider.use", "openai") != "deny" ||
		policy(readOnly.Policies, "provider.use", "anthropic") != "allow" || readOnly.Automations || readOnly.Snapshots || len(readOnly.MCP.Servers) != 0 {
		t.Fatalf("%+v", readOnly)
	}
	root := t.TempDir()
	write := decode(config{Sandbox: "workspace-write", Network: true, Roots: []string{root}}, []string{"/snap/lib"}, []string{"/bin/cx", "node", "mcp-tools"})
	for action, want := range map[string]string{"edit": "allow", "shell": "allow", "webfetch": "allow", "websearch": "deny",
		"cxrun_ask": "allow", "evil_write": "deny", "execute": "deny", "question": "deny"} {
		if got := effective(write, action, "x"); got != want {
			t.Errorf("workspace-write %s = %s", action, got)
		}
	}
	if policy(write.Policies, "mcp.use", jobToolServerName) != "allow" || policy(write.Policies, "mcp.use", "evil") != "deny" ||
		effective(write, "external_directory", "/elsewhere/x") != "deny" || effective(write, "external_directory", "/snap/lib/x") != "allow" ||
		effective(write, "external_directory", filepath.ToSlash(root)+"/x") != "allow" {
		t.Fatalf("%+v", write)
	}
	// Agent rules appended after the job's rules cannot re-enable what policies deny.
	loosened := write
	loosened.Permissions = append(slices.Clone(write.Permissions), rule{"*", "*", "allow"})
	if effective(loosened, "evil_write", "x") != "deny" || effective(loosened, "question", "x") != "deny" {
		t.Fatal("policies must hold against later agent rules")
	}
	server := write.MCP.Servers[jobToolServerName]
	if server.Type != "local" || !slices.Equal(server.Command, []string{"/bin/cx", "node", "mcp-tools"}) || server.Timeout.Execution != jobToolTimeout.Milliseconds() {
		t.Fatalf("%+v", write.MCP)
	}
	search := decode(config{Sandbox: "read-only", WebSearch: true}, nil, nil)
	if effective(search, "webfetch", "x") != "allow" || effective(search, "websearch", "x") != "allow" {
		t.Fatalf("%+v", search)
	}
	danger := decode(config{Sandbox: dangerFullAccess}, nil, nil)
	if effective(danger, "shell", "x") != "allow" || effective(danger, "execute", "x") != "allow" || policy(danger.Policies, "mcp.use", "evil") != "allow" ||
		effective(danger, "question", "x") != "deny" {
		t.Fatalf("%+v", danger)
	}
}

func TestOpencodeControlEnvironment(t *testing.T) {
	dir := t.TempDir()
	work := filepath.Join(dir, "checkout")
	r := &runner{dir: filepath.Join(dir, "job"), c: config{Model: "anthropic/m", Sandbox: "read-only", Dir: work}}
	control, err := r.opencodeEnv(work, false)
	if err != nil {
		t.Fatal(err)
	}
	inherited := []string{"PWD=/source", "OPENCODE_CONFIG_PROJECT_DISABLE=0", "OPENCODE_CONFIG_DIR=/home/me/.config/opencode",
		"OPENCODE_CONFIG=/home/me/loose.json", "OPENCODE_CONFIG_CONTENT={}", "OPENCODE_FILEWATCHER_DISABLE=0", "KEEP=1"}
	env := overrideEnv(inherited, control)
	value := func(key string) (string, int) {
		n, v := 0, ""
		for _, e := range env {
			if k, val, _ := strings.Cut(e, "="); k == key {
				n++
				v = val
			}
		}
		return v, n
	}
	for key, want := range map[string]string{"PWD": work, "OPENCODE_CONFIG_PROJECT_DISABLE": "1", "OPENCODE_DISABLE_PROJECT_CONFIG": "1",
		"OPENCODE_FILEWATCHER_DISABLE": "1", "OPENCODE_DISABLE_FILEWATCHER": "1", "OPENCODE_DISABLE_AUTOUPDATE": "1",
		"OPENCODE_CONFIG_DIR": filepath.Join(r.dir, "opencode"), "KEEP": "1"} {
		if got, n := value(key); got != want || n != 1 {
			t.Errorf("%s = %q (%d entries), want %q", key, got, n, want)
		}
	}
	if _, n := value("OPENCODE_CONFIG"); n != 0 {
		t.Error("an inherited OPENCODE_CONFIG file must not load")
	}
	if content, _ := value("OPENCODE_CONFIG_CONTENT"); !strings.Contains(content, `"tool.use"`) {
		t.Errorf("job configuration lost: %s", content)
	}
	if info, statErr := os.Stat(filepath.Join(r.dir, "opencode")); statErr != nil || !info.IsDir() {
		t.Fatalf("private configuration directory: %v", statErr)
	}
	r.c.Sandbox = dangerFullAccess
	if control, err = r.opencodeEnv(work, false); err != nil || slices.ContainsFunc(control, func(e string) bool { return strings.HasPrefix(e, "OPENCODE_CONFIG_DIR") }) {
		t.Fatalf("danger-full-access keeps the account configuration: %v %v", control, err)
	}
	opencode, _ := lookupEngine("opencode")
	if opencode.loginState([]byte(`[{"id":"openai","connections":[{"type":"credential","method":"oauth"}]}]`), nil) != "logged_in" ||
		opencode.loginState([]byte(`[{"id":"google","connections":[{"type":"env","name":"GEMINI_API_KEY"}]}]`), nil) != "logged_in" ||
		opencode.loginState([]byte("[\n  {\n    \"id\": \"anthropic\",\n    \"connections\": []\n  }\n]"), nil) != "logged_out" ||
		opencode.loginState([]byte(`[]`), nil) != "logged_out" {
		t.Fatal("login means at least one connection")
	}
}

func TestOpencodeOptionChecks(t *testing.T) {
	opencode, _ := lookupEngine("opencode")
	image, _ := json.Marshal([]fields{{"type": "image", "url": "https://x/y.png"}})
	local, _ := json.Marshal([]fields{{"type": "text", "text": "x"}, {"type": "localImage", "path": "/i.png"}})
	imageOnly, _ := json.Marshal([]fields{{"type": "text", "text": "  \n"}, {"type": "localImage", "path": "/i.png"}})
	blank, _ := json.Marshal([]fields{{"type": "text", "text": " \t"}})
	model := "anthropic/claude-haiku-5-5"
	for i, tc := range []struct {
		want     string
		o        options
		c        config
		approval bool
	}{
		{"", options{input: string(local)}, config{Model: model, Sandbox: "workspace-write", Network: true, Effort: "high", JobTools: true, Roots: []string{"/r"}, ForkThread: "ses", Env: map[string]string{"GOFLAGS": "-mod=mod"}}, false},
		{"", options{}, config{Model: model, Sandbox: "read-only", WebSearch: true}, false},
		{"needs --model PROVIDER/MODEL", options{}, config{Sandbox: "read-only"}, false},
		{"needs --model PROVIDER/MODEL", options{}, config{Model: "haiku", Sandbox: "read-only"}, false},
		{"--effort, not MODEL#VARIANT", options{}, config{Model: model + "#low", Sandbox: "read-only"}, false},
		{"--env OPENCODE_CONFIG_CONTENT is set by engine opencode", options{}, config{Model: model, Sandbox: "read-only", Env: map[string]string{"OPENCODE_CONFIG_CONTENT": "{}"}}, false},
		{"--env pwd is set by engine opencode", options{}, config{Model: model, Sandbox: "read-only", Env: map[string]string{"pwd": "/x"}}, false},
		{"network isolation for workspace-write", options{}, config{Model: model, Sandbox: "workspace-write"}, false},
		{"--own not supported by engine opencode", options{}, config{Model: model, Sandbox: "workspace-write", Network: true, Own: []string{"src"}}, false},
		{"fork --through not supported by engine opencode", options{}, config{Model: model, Sandbox: "read-only", ForkThread: "ses", Through: "t"}, false},
		{"--approval-timeout not supported by engine opencode", options{}, config{Model: model, Sandbox: "read-only"}, true},
		{`input type "image" not supported by engine opencode`, options{input: string(image)}, config{Model: model, Sandbox: "read-only"}, false},
		{"needs message text with attached images", options{input: string(imageOnly)}, config{Model: model, Sandbox: "read-only"}, false},
		{"empty input", options{input: string(blank)}, config{Model: model, Sandbox: "read-only"}, false},
	} {
		err := tc.c.checkEngineOptions(opencode, tc.o, tc.approval)
		if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
			t.Fatalf("case %d: %v", i, err)
		}
	}
	for _, op := range []string{"compact", "approve", "rpc"} {
		if commandNeeds[op](opencode.caps()) {
			t.Fatalf("opencode must not offer %s", op)
		}
	}
	if !commandNeeds["fork"](opencode.caps()) || !commandNeeds["resume"](opencode.caps()) || opencode.caps().Steer {
		t.Fatal("opencode capabilities")
	}
}

// opencodeFixture is a fake opencode CLI. `run` streams one step for the session it continues
// (ses_main for a new session) and counts runs per session; `api` answers session totals
// (0.25 USD and 39 tokens per run, plus a subagent session worth 1 USD under ses_main), forks
// to ses_fork and archives. FIXTURE_HOLD makes a run start a detached marked helper, write
// its PID, and wait.
const opencodeFixture = `#!/bin/sh
rec="$FIXTURE_RECORD"
if [ "$1" = auth ]; then
  echo '{"connections":[{"id":"fixture"}]}'
  exit 0
fi
if [ "$1" = api ]; then
  printf '%s\n' "$*" >> "$rec/api"
  [ -f "$rec/api-fail" ] && exit 1
  sid=$(printf '%s\n' "$*" | sed -n 's/.*sessionID=\([a-z_]*\).*/\1/p')
  case "$3" in
    session.get)
      n=$(cat "$rec/runs-$sid" 2>/dev/null || echo 0)
      echo "{\"data\":{\"id\":\"$sid\",\"cost\":$(awk "BEGIN{print $n*0.25}"),\"tokens\":{\"input\":$((n*10)),\"output\":$((n*5)),\"reasoning\":$((n*1)),\"cache\":{\"read\":$((n*20)),\"write\":$((n*3))}}}}" ;;
    session.list)
      case "$*" in
        *parentID=ses_main*) echo '{"data":[{"id":"ses_child","time":{"updated":'"$(cat "$rec/child-updated" 2>/dev/null || echo 0)"'},"cost":1,"tokens":{"input":100,"output":0,"reasoning":0,"cache":{"read":0,"write":0}}}],"cursor":{"next":"page2"}}' ;;
        *) echo '{"data":[],"cursor":{"next":null}}' ;;
      esac ;;
    session.fork) echo '{"data":{"id":"ses_fork"}}' ;;
    session.update) echo '{}' ;;
    *) exit 5 ;;
  esac
  exit 0
fi
msg=$(cat)
printf '%s\n' "$*" >> "$rec/args"
printf '%s|%s\n' "$PWD" "$OPENCODE_CONFIG_DIR" >> "$rec/env"
printf '%s\n' "$OPENCODE_CONFIG_CONTENT" > "$rec/config"
case "$*" in
  *"--session "*) s=$(printf '%s\n' "$*" | sed -n 's/.*--session \([a-z_]*\).*/\1/p') ;;
  *) s=ses_main ;;
esac
case "$msg" in
  *fail*) exit 3 ;;
esac
n=$(cat "$rec/runs-$s" 2>/dev/null || echo 0); echo $((n+1)) > "$rec/runs-$s"
echo '{"type":"step_start","sessionID":"'$s'","part":{"messageID":"m1","type":"step-start"}}'
if [ -n "$FIXTURE_HOLD" ]; then
  python3 -c 'import os, signal, time; os.setpgrp(); signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(300)' &
  echo $! > "$rec/helper"
  echo '{"type":"step_finish","sessionID":"'$s'","part":{"type":"step-finish","reason":"tool-calls","cost":0.25,"tokens":{"input":10,"output":5,"reasoning":1,"cache":{"read":20,"write":3}}}}'
  echo '{"type":"step_start","sessionID":"'$s'","part":{"messageID":"m2","type":"step-start"}}'
  sleep 300
fi
echo '{"type":"tool_use","sessionID":"'$s'","part":{"messageID":"m1","type":"tool","tool":"read","state":{"status":"completed","input":{"path":"input.txt"}}}}'
echo '{"type":"text","sessionID":"'$s'","part":{"messageID":"m2","type":"text","text":"answer"}}'
echo '{"type":"step_finish","sessionID":"'$s'","part":{"messageID":"m2","type":"step-finish","reason":"stop","cost":0.25,"tokens":{"input":10,"output":5,"reasoning":1,"cache":{"read":20,"write":3}}}}'
`

func opencodeRuns(t *testing.T) (*testRuns, string) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("POSIX fixture")
	}
	h := newRuns(t, "")
	record := t.TempDir()
	t.Setenv("FIXTURE_RECORD", record)
	t.Setenv("PWD", filepath.Join(record, "source"))
	t.Setenv("OPENCODE_CONFIG_DIR", filepath.Join(record, "account-config"))
	if err := os.WriteFile(filepath.Join(filepath.Dir(h.work), "opencode"), []byte(opencodeFixture), 0700); err != nil {
		t.Fatal(err)
	}
	return h, record
}

func TestOpencodeConversation(t *testing.T) {
	h, record := opencodeRuns(t)
	h.withClock("conversation")
	done := h.start("conversation", "--engine", "opencode", "--model", "anthropic/fixture", "--effort", "low")
	first := h.await("conversation", func(s status) bool { return s.Finished == 1 && s.State == "waiting" })
	// The first turn includes the subagent session the stream does not show.
	if u := readUsage(first.Usage); u == nil || *u.Total.Cost != 1.25 || *u.Turn.Cost != 1.25 || *u.Total.Total != 139 || u.Total.Partial {
		t.Fatalf("first usage: %s", first.Usage)
	}
	if err := h.ctl("say", "conversation", "follow"); err != nil {
		t.Fatal(err)
	}
	if err := h.idleExit("conversation", done, func(s status) bool { return s.Finished == 2 && s.State == "waiting" }); err != nil {
		stderr, _ := os.ReadFile(filepath.Join(h.root, "conversation", "server.stderr.log"))
		t.Fatalf("%v\n%s", err, stderr)
	}
	s := h.await("conversation", func(s status) bool { return s.State == "done" })
	if s.CompletedStatus != "completed" || s.Thread != "ses_main" {
		t.Fatalf("unexpected result: %+v", s)
	}
	summary := readUsage(s.Usage)
	if summary == nil || *summary.Total.Cost != 1.5 || *summary.Turn.Cost != 0.25 || *summary.Total.Total != 100+2*39 ||
		*summary.Total.Cached != 40 || *summary.Turn.Output != 6 {
		t.Fatalf("usage: %s", s.Usage)
	}
	report, err := readTurnReport(h.ctx, filepath.Join(h.root, "conversation"), s.LastCompleted)
	if err != nil || string(report) != "answer" {
		t.Fatalf("report %q: %v", report, err)
	}
	meta, err := readTurnMetadata(filepath.Join(h.root, "conversation"), s.LastCompleted)
	if err != nil {
		t.Fatal(err)
	}
	if len(meta.Reads) != 1 || meta.Reads[0].Path != "input.txt" || meta.Reads[0].Source != "structured" {
		t.Fatalf("reads %+v", meta.Reads)
	}

	// The fork exists as soon as the child starts, before its first message.
	child := make(chan error, 1)
	go func() { child <- h.ctl("fork", "child", "conversation") }()
	waiting := h.await("child", func(s status) bool { return s.State == "waiting" && s.Finished == 0 && s.Thread != "" })
	if waiting.Thread != "ses_fork" {
		t.Fatalf("fork: %+v", waiting)
	}
	if err = h.ctl("say", "child", "branch"); err != nil {
		t.Fatal(err)
	}
	forked := h.await("child", func(s status) bool { return s.Finished == 1 && s.State == "waiting" })
	if forked.Thread != "ses_fork" || forked.CompletedStatus != "completed" || *readUsage(forked.Usage).Total.Cost != 0.25 {
		t.Fatalf("fork: %+v %s", forked, forked.Usage)
	}
	if err = h.ctl("close", "child"); err != nil {
		t.Fatal(err)
	}
	if err = <-child; err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(record, "args"))
	if err != nil {
		t.Fatal(err)
	}
	calls := strings.Split(strings.TrimSpace(string(b)), "\n")
	if len(calls) != 3 || !strings.Contains(calls[0], "--title cx conversation") || !strings.Contains(calls[0], "--model anthropic/fixture#low") ||
		!strings.Contains(calls[1], "--session ses_main") || !strings.Contains(calls[2], "--session ses_fork") || strings.Contains(calls[2], "--fork") {
		t.Fatalf("calls: %q", calls)
	}
	api, _ := os.ReadFile(filepath.Join(record, "api"))
	if !strings.Contains(string(api), "session.fork --param sessionID=ses_main") || !strings.Contains(string(api), "session.update --param sessionID=ses_fork") ||
		!strings.Contains(string(api), "cursor=page2") || !strings.Contains(string(api), `session.update --param sessionID=ses_main --data {"archived":true}`) ||
		!strings.Contains(string(api), `session.update --param sessionID=ses_child`) {
		t.Fatalf("api calls: %s", api)
	}
	envs, _ := os.ReadFile(filepath.Join(record, "env"))
	for _, line := range strings.Split(strings.TrimSpace(string(envs)), "\n") {
		pwd, configDir, _ := strings.Cut(line, "|")
		if pwd == filepath.Join(record, "source") || strings.Contains(configDir, "account-config") || !strings.HasSuffix(configDir, string(filepath.Separator)+"opencode") {
			t.Fatalf("inherited environment reached OpenCode: %s", envs)
		}
	}
	var cfg struct{ Policies []fields }
	if b, err = os.ReadFile(filepath.Join(record, "config")); err != nil || json.Unmarshal(b, &cfg) != nil || len(cfg.Policies) == 0 {
		t.Fatalf("config %s: %v", b, err)
	}
}

func TestOpencodePartialUsage(t *testing.T) {
	h, record := opencodeRuns(t)
	if err := os.WriteFile(filepath.Join(record, "api-fail"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	h.withClock("partial")
	done := h.start("partial", "--engine", "opencode", "--model", "anthropic/fixture")
	s := h.await("partial", func(s status) bool { return s.Finished == 1 && s.State == "waiting" })
	u := readUsage(s.Usage)
	if u == nil || !u.Total.Partial || !u.Turn.Partial || *u.Total.Cost != 0.25 {
		t.Fatalf("usage: %s", s.Usage)
	}
	if err := h.idleExit("partial", done, func(s status) bool { return s.State == "waiting" }); err != nil {
		t.Fatal(err)
	}
}
