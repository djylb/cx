package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strings"
)

// agyEvent is one line of the Antigravity CLI's stream-json output.
type agyEvent struct {
	Step           *agyStep   `json:"step_update"`
	Result         *agyResult `json:"result"`
	Event          string     `json:"event"`
	ConversationID string     `json:"conversation_id"`
}

type agyStep struct {
	Usage    *agyUsage `json:"usage"`
	Error    *agyError `json:"error"`
	ToolInfo struct {
		Parameters map[string]json.RawMessage `json:"parameters"`
	} `json:"tool_info"`
	Conversation string `json:"conversation_id"`
	State        string `json:"state"`
	Type         string `json:"step_type"`
	Tool         string `json:"tool_name"`
	TextDelta    string `json:"text_delta"`
}

type agyError struct {
	Type    string `json:"type"`
	Message string `json:"message"`
}

type agyResult struct {
	Usage        *agyUsage       `json:"usage"`
	Error        json.RawMessage `json:"error"`
	Conversation string          `json:"conversation_id"`
	Status       string          `json:"status"`
	Response     string          `json:"response"`
}

// agyUsage counts input without cache reads; thinking is part of output.
type agyUsage struct {
	Input     int64 `json:"input_tokens"`
	Output    int64 `json:"output_tokens"`
	CacheRead int64 `json:"cache_read_tokens"`
}

func (u agyUsage) counts() tokenCounts {
	in := u.Input + u.CacheRead
	return tokenCounts{TotalTokens: in + u.Output, InputTokens: in, CachedInputTokens: u.CacheRead, OutputTokens: u.Output}
}

func (r agyResult) failure() string {
	if len(r.Error) == 0 || string(r.Error) == "null" {
		return ""
	}
	var text string
	if json.Unmarshal(r.Error, &text) == nil {
		return text
	}
	var e agyError
	if json.Unmarshal(r.Error, &e) == nil && e.Message != "" {
		return e.Message
	}
	return string(r.Error)
}

// agyText converts cx input parts to the text of one stream-json user message.
// The CLI accepts only text blocks.
func agyText(parts []json.RawMessage) (string, error) {
	var texts []string
	for _, raw := range parts {
		var p struct{ Type, Text string }
		if err := json.Unmarshal(raw, &p); err != nil {
			return "", err
		}
		if p.Type != "text" {
			return "", fmt.Errorf("input type %q not supported by engine agy", p.Type)
		}
		texts = append(texts, p.Text)
	}
	if len(texts) == 0 {
		return "", errors.New("empty input")
	}
	return strings.Join(texts, "\n\n"), nil
}

// agySettings maps the job sandbox onto session-only CLI settings. Deny rules win over
// every allow rule and every mode, so read-only and protected paths rely on them.
// Reads are allowed everywhere: headless mode denies any unapproved read outside the
// workspace it trusts, and snapshot checkouts are never trusted.
//   - read-only: no file writes, commands or MCP tools.
//   - workspace-write: workspace edits, commands in the OS terminal sandbox, extra
//     writable roots by rule, read-only project members denied.
//   - danger-full-access: permission checks skipped by flag.
func (c *config) agySettings(roots, protected []string) ([]byte, error) {
	allow, deny := []string{"read_file(*)"}, []string(nil)
	settings := fields{"agentMode": ""}
	switch c.Sandbox {
	case "workspace-write":
		settings["agentMode"] = "accept-edits"
		settings["enableTerminalSandbox"] = true
		allow = append(allow, "command(*)")
		for _, root := range roots {
			allow = append(allow, "write_file("+root+")")
		}
		for _, root := range protected {
			deny = append(deny, "write_file("+root+")")
		}
		deny = append(deny, "mcp(*)")
	case dangerFullAccess:
	default:
		deny = append(deny, "write_file(*)", "command(*)", "mcp(*)")
	}
	if c.Network || c.WebSearch {
		allow = append(allow, "read_url(*)")
	} else if c.Sandbox != dangerFullAccess {
		deny = append(deny, "read_url(*)", "execute_url(*)", "download_url(*)")
	}
	settings["permissions"] = fields{"allow": nonNil(allow), "deny": nonNil(deny)}
	return json.Marshal(settings)
}

func nonNil(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

func (c *config) agyArgs(conversation string, settings []byte, dirs []string) []string {
	args := []string{"--output-format", "stream-json", "--input-format", "stream-json", "--disable-slash-commands"}
	if conversation != "" {
		args = append(args, "--conversation", conversation)
	}
	if c.Model != "" {
		args = append(args, "--model", c.Model)
	}
	if c.Effort != "" {
		args = append(args, "--effort", c.Effort)
	}
	for _, dir := range dirs {
		args = append(args, "--add-dir", dir)
	}
	switch c.Sandbox {
	case dangerFullAccess:
		args = append(args, "--dangerously-skip-permissions")
	case "workspace-write":
		args = append(args, "--sandbox")
	}
	return append(args, "--settings", string(settings))
}

// agyTurns adapts the Antigravity CLI's stream-json print mode to the per-turn engine.
type agyTurns struct {
	result *agyResult
	usage  tokenCounts
}

func (t *agyTurns) reset() { *t = agyTurns{} }

func (*agyTurns) detaches() bool { return false }

func (*agyTurns) command(r *runner, input any) (*exec.Cmd, []string, error) {
	raw, err := json.Marshal(input)
	if err != nil {
		return nil, nil, err
	}
	var parts []json.RawMessage
	if err = json.Unmarshal(raw, &parts); err != nil {
		return nil, nil, err
	}
	text, err := agyText(parts)
	if err != nil {
		return nil, nil, err
	}
	var roots, protected []string
	if r.c.Sandbox == "workspace-write" {
		checkout, findErr := findSnapshotCheckout(r.root, r.c.Dir)
		if findErr != nil {
			return nil, nil, findErr
		}
		if roots, err = r.c.checkoutWriteRoots(checkout); err != nil {
			return nil, nil, err
		}
		members, membersErr := checkout.memberRoots()
		if membersErr != nil {
			return nil, nil, membersErr
		}
		for i, member := range members {
			if checkout.manifest.Repositories[i].Readonly {
				protected = append(protected, member)
			}
		}
		roots = append(roots, r.c.Roots...)
	}
	settings, err := r.c.agySettings(roots, protected)
	if err != nil {
		return nil, nil, err
	}
	message, err := json.Marshal(fields{"event": "user", "message": fields{"content": text}})
	if err != nil {
		return nil, nil, err
	}
	cmd := exec.Command("agy", r.c.agyArgs(r.s.Thread, settings, roots)...)
	cmd.Dir = r.c.Dir
	cmd.Stdin = bytes.NewReader(append(message, '\n'))
	return cmd, nil, nil
}

func (*agyTurns) session(e agyEvent) string {
	switch {
	case e.ConversationID != "":
		return e.ConversationID
	case e.Result != nil:
		return e.Result.Conversation
	}
	return ""
}

// The CLI has no fork command, so jobs never ask it to fork.
func (*agyTurns) fork(*runner) (string, error) {
	return "", errors.New("fork not supported by engine agy")
}

func (t *agyTurns) event(r *runner, e agyEvent) error {
	switch {
	case e.Step != nil:
		s := e.Step
		if s.Type != "user_input" {
			r.firstTurnWithoutActivity = false
		}
		if s.State == "ACTIVE" || s.State == "RUNNING" {
			return nil
		}
		if s.Usage != nil {
			t.usage.add(s.Usage.counts())
		}
		switch s.Type {
		case "agent_response":
			// Streamed text arrives as deltas; the result carries the whole reply.
			return nil
		case "tool":
			if s.State == "DONE" && (s.Tool == "read_file" || s.Tool == "view_file") {
				var path string
				if p, ok := s.ToolInfo.Parameters["Path"]; ok && json.Unmarshal(p, &path) == nil && path != "" {
					r.recordReadPaths(r.s.Turn, r.c.Dir, []string{path}, "agy/"+s.Tool)
				}
			}
			detail := s.Tool
			if s.Error != nil {
				detail += ": " + s.Error.Message
			}
			return r.localEvent("agy/tool", r.c.secret.text(detail))
		}
	case e.Result != nil:
		t.result = e.Result
		if e.Result.Response != "" {
			return r.engineEvent("item/completed", fields{"item": fields{"type": "agentMessage", "text": e.Result.Response}})
		}
	}
	return nil
}

func (t *agyTurns) outcome(_ *runner, exitErr error) turnOutcome {
	if t.result == nil {
		return turnOutcome{failed: true, usage: partialUsage(t.usage)}
	}
	o := turnOutcome{text: t.result.Response, failed: exitErr != nil || t.result.Status != "SUCCESS"}
	if failure := t.result.failure(); failure != "" {
		o.text = failure
		o.rateLimited = rateLimitMessage(failure)
	}
	if o.text == "" {
		// Headless mode reports auto-denied permissions only on stderr.
		o.failed, o.text = true, "Antigravity returned no reply; see server.stderr.log"
	}
	if t.result.Usage != nil {
		counts := t.result.Usage.counts()
		o.usage = &counts
	} else {
		o.usage = partialUsage(t.usage)
	}
	return o
}

func partialUsage(u tokenCounts) *tokenCounts {
	if u.TotalTokens == 0 {
		return nil
	}
	u.Partial = true
	return &u
}
