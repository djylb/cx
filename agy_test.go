package main

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
)

func TestAgySettingsBySandbox(t *testing.T) {
	type perms struct{ Allow, Deny []string }
	decode := func(t *testing.T, c config, roots, protected []string) (string, perms, map[string]any) {
		t.Helper()
		raw, err := c.agySettings(roots, protected)
		if err != nil {
			t.Fatal(err)
		}
		var s struct {
			AgentMode   string `json:"agentMode"`
			Permissions perms
		}
		var all map[string]any
		if err = json.Unmarshal(raw, &s); err != nil || json.Unmarshal(raw, &all) != nil {
			t.Fatalf("settings %s: %v", raw, err)
		}
		return s.AgentMode, s.Permissions, all
	}
	mode, p, _ := decode(t, config{Sandbox: "read-only"}, nil, nil)
	if !slices.Contains(p.Allow, "read_file(*)") {
		t.Fatalf("reads not allowed everywhere: %+v", p)
	}
	for _, rule := range []string{"write_file(*)", "command(*)", "mcp(*)", "read_url(*)"} {
		if !slices.Contains(p.Deny, rule) {
			t.Fatalf("read-only deny %v lacks %s", p.Deny, rule)
		}
	}
	if mode != "" || len(p.Allow) != 1 {
		t.Fatalf("read-only mode %q allow %v", mode, p.Allow)
	}
	mode, p, all := decode(t, config{Sandbox: "workspace-write", Network: true}, []string{"/w/extra"}, []string{"/w/ro"})
	if mode != "accept-edits" || all["enableTerminalSandbox"] != true {
		t.Fatalf("workspace-write settings %v", all)
	}
	if !slices.Contains(p.Allow, "command(*)") || !slices.Contains(p.Allow, "write_file(/w/extra)") || !slices.Contains(p.Allow, "read_url(*)") {
		t.Fatalf("workspace-write allow %v", p.Allow)
	}
	if !slices.Contains(p.Deny, "write_file(/w/ro)") || slices.Contains(p.Deny, "write_file(*)") || slices.Contains(p.Deny, "read_url(*)") {
		t.Fatalf("workspace-write deny %v", p.Deny)
	}
	args := (&config{Sandbox: dangerFullAccess, Model: "m", Effort: "high"}).agyArgs("conv", []byte("{}"), nil)
	for _, want := range []string{"--dangerously-skip-permissions", "--conversation", "conv", "--model", "--effort", "--input-format"} {
		if !slices.Contains(args, want) {
			t.Fatalf("args %v lack %s", args, want)
		}
	}
	if args := (&config{Sandbox: "workspace-write"}).agyArgs("", []byte("{}"), []string{"/w/extra"}); !slices.Contains(args, "--sandbox") || !slices.Contains(args, "--add-dir") || slices.Contains(args, "--conversation") {
		t.Fatalf("workspace-write args %v", args)
	}
}

func TestAgyStreamOutcome(t *testing.T) {
	lines := []string{
		`{"event":"init","conversation_id":"c1","init":{"cwd":"/w"}}`,
		`{"event":"step_update","step_update":{"conversation_id":"c1","state":"DONE","step_type":"agent_response","usage":{"input_tokens":100,"output_tokens":20,"cache_read_tokens":50}}}`,
		`{"event":"result","result":{"conversation_id":"c1","status":"SUCCESS","response":"PONG\n","usage":{"input_tokens":300,"output_tokens":40,"thinking_tokens":5,"cache_read_tokens":100}}}`,
	}
	var turns agyTurns
	var session string
	var result *agyResult
	for _, line := range lines {
		var e agyEvent
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			t.Fatal(err)
		}
		if id := turns.session(e); id != "" {
			session = id
		}
		if e.Step != nil && e.Step.Usage != nil {
			turns.usage.add(e.Step.Usage.counts())
		}
		if e.Result != nil {
			result = e.Result
		}
	}
	turns.result = result
	o := turns.outcome(nil, nil)
	if session != "c1" || o.failed || strings.TrimSpace(o.text) != "PONG" {
		t.Fatalf("session %q outcome %+v", session, o)
	}
	if o.usage == nil || o.usage.InputTokens != 400 || o.usage.CachedInputTokens != 100 || o.usage.OutputTokens != 40 || o.usage.TotalTokens != 440 {
		t.Fatalf("usage %+v", o.usage)
	}
	failed := agyTurns{result: &agyResult{Status: "ERROR", Error: json.RawMessage(`"rate limit reached"`)}}
	if o = failed.outcome(nil, nil); !o.failed || !o.rateLimited || o.text != "rate limit reached" {
		t.Fatalf("error outcome %+v", o)
	}
	if o = (&agyTurns{usage: tokenCounts{TotalTokens: 5}}).outcome(nil, nil); !o.failed || o.usage == nil || !o.usage.Partial {
		t.Fatalf("missing result outcome %+v", o)
	}
}

func TestAgyTextOnlyInput(t *testing.T) {
	if _, err := agyText([]json.RawMessage{json.RawMessage(`{"type":"localImage","path":"a.png"}`)}); err == nil {
		t.Fatal("image input accepted")
	}
	if text, err := agyText([]json.RawMessage{json.RawMessage(`{"type":"text","text":"a"}`), json.RawMessage(`{"type":"text","text":"b"}`)}); err != nil || text != "a\n\nb" {
		t.Fatalf("text %q err %v", text, err)
	}
}

const agyConversationFixture = `#!/bin/sh
if [ "$1" = usage ] || [ "$1" = --version ]; then
  echo fixture
  exit 0
fi
if [ -n "$FIXTURE_RECORD" ]; then
  printf '%s\n' "$*" >> "$FIXTURE_RECORD/args"
fi
read -r msg
case "$msg" in
  *task*) while [ ! -f release-first ]; do sleep .02; done ;;
  *follow*) case "$*" in *"--conversation fixture-session"*) ;; *) exit 2 ;; esac ;;
  *) exit 3 ;;
esac
echo '{"event":"init","conversation_id":"fixture-session","init":{}}'
echo '{"event":"result","result":{"conversation_id":"fixture-session","status":"SUCCESS","response":"answer","usage":{"input_tokens":3,"output_tokens":2,"cache_read_tokens":1}}}'
`
