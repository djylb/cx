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
	"time"
)

// opencodeControlEnv names the variables cx sets for every OpenCode process of a job. OpenCode
// reads OPENCODE_CONFIG_PROJECT_DISABLE before OPENCODE_DISABLE_PROJECT_CONFIG and
// OPENCODE_FILEWATCHER_DISABLE before OPENCODE_DISABLE_FILEWATCHER, so both names are set.
var opencodeControlEnv = []string{
	"OPENCODE_CONFIG_CONTENT", "OPENCODE_CONFIG_DIR", "OPENCODE_CONFIG",
	"OPENCODE_CONFIG_PROJECT_DISABLE", "OPENCODE_DISABLE_PROJECT_CONFIG",
	"OPENCODE_FILEWATCHER_DISABLE", "OPENCODE_DISABLE_FILEWATCHER", "OPENCODE_DISABLE_AUTOUPDATE", "PWD",
}

// opencodeCallTimeout bounds one CLI/API call, including any standalone server.
const opencodeCallTimeout = 30 * time.Second

// checkOpencode validates --model and rejects --env values that would replace the job's
// OpenCode controls.
func (c *config) checkOpencode() error {
	if _, err := opencodeProvider(c.Model); err != nil {
		return err
	}
	for key := range c.Env {
		if slices.ContainsFunc(opencodeControlEnv, func(k string) bool { return strings.EqualFold(k, key) }) {
			return fmt.Errorf("--env %s is set by engine opencode", key)
		}
	}
	return nil
}

// opencodeProvider returns the provider of a "provider/model" --model value. Effort selects the
// model variant, so the value itself carries none.
func opencodeProvider(model string) (string, error) {
	provider, name, ok := strings.Cut(model, "/")
	switch {
	case model == "":
		return "", errors.New("engine opencode needs --model PROVIDER/MODEL")
	case !ok || provider == "" || name == "":
		return "", fmt.Errorf("engine opencode needs --model PROVIDER/MODEL, not %q", model)
	case strings.Contains(model, "#"):
		return "", errors.New("engine opencode selects the model variant with --effort, not MODEL#VARIANT")
	}
	return provider, nil
}

// opencodeMessage converts cx input parts into the message text and attached files.
// `opencode run` requires message text; attachments do not count as one.
func opencodeMessage(parts []json.RawMessage) (string, []string, error) {
	var texts, files []string
	for _, raw := range parts {
		var p struct{ Type, Text, Path string }
		if err := json.Unmarshal(raw, &p); err != nil {
			return "", nil, err
		}
		switch p.Type {
		case "text":
			if strings.TrimSpace(p.Text) != "" {
				texts = append(texts, p.Text)
			}
		case "localImage":
			if p.Path == "" {
				return "", nil, errors.New("localImage input needs a path")
			}
			files = append(files, p.Path)
		default:
			return "", nil, fmt.Errorf("input type %q not supported by engine opencode", p.Type)
		}
	}
	if len(texts) == 0 {
		if len(files) != 0 {
			return "", nil, errors.New("engine opencode needs message text with attached images")
		}
		return "", nil, errors.New("empty input")
	}
	return strings.Join(texts, "\n\n"), files, nil
}

// opencodeArgs continues the job's session, or starts one titled after the job, which also
// skips OpenCode's title model call. A fork's session exists before its first turn. The
// run's --archived flag leaves sessions listed in v2.4.2, so outcome archives them.
func (c *config) opencodeArgs(session, title string, files []string) []string {
	args := []string{"run", "--standalone", "--format", "json", "--auto"}
	if session != "" {
		args = append(args, "--session", session)
	} else {
		args = append(args, "--title", title)
	}
	model := c.Model
	if c.Effort != "" {
		model += "#" + c.Effort
	}
	args = append(args, "--model", model)
	for _, f := range files {
		args = append(args, "--file", f)
	}
	return args
}

func permissionRule(action, resource, effect string) fields {
	return fields{"action": action, "resource": resource, "effect": effect}
}

// opencodeActions lists the permission actions a sandboxed job may use. OpenCode's write and
// patch tools check "edit", MCP tools check SERVER_TOOL, and tools outside the list,
// including Code Mode and its built-in tools, are removed.
func (c *config) opencodeActions(jobTools bool) []string {
	actions := []string{"read", "glob", "grep", "skill", "subagent"}
	if c.Sandbox == "workspace-write" {
		actions = append(actions, "edit", "shell")
	}
	if c.Network || c.WebSearch {
		actions = append(actions, "webfetch")
	}
	if c.WebSearch {
		actions = append(actions, "websearch")
	}
	if jobTools {
		actions = append(actions, jobToolServerName+"_*")
	}
	return actions
}

// opencodeConfig maps the job onto OpenCode configuration. In read-only and workspace-write
// the permission rules deny every action, then allow the job's actions, which also removes
// every other tool from the model's view. Policies repeat the list as tool.use rules, which
// agent permission rules cannot loosen, and admit only the job's MCP server. In
// workspace-write, tool paths outside the workspace must lie in a writable root; shell
// commands keep the account's file and network access, because OpenCode has no OS sandbox.
// danger-full-access keeps OpenCode's defaults. Questions nobody can answer are denied, and
// only the job's provider may serve model calls.
func (c *config) opencodeConfig(provider string, roots []string, toolServer []string) (string, error) {
	rules := []fields{permissionRule("question", "*", "deny")}
	policies := []fields{permissionRule("provider.use", "*", "deny"), permissionRule("provider.use", provider, "allow")}
	if c.Sandbox != dangerFullAccess {
		rules = []fields{permissionRule("*", "*", "deny")}
		policies = append(policies, permissionRule("tool.use", "*", "deny"))
		for _, action := range c.opencodeActions(len(toolServer) > 0) {
			rules = append(rules, permissionRule(action, "*", "allow"))
			policies = append(policies, permissionRule("tool.use", action+":*", "allow"))
		}
		policies = append(policies, permissionRule("mcp.use", "*", "deny"))
		if len(toolServer) > 0 {
			policies = append(policies, permissionRule("mcp.use", jobToolServerName, "allow"))
		}
		if c.Sandbox == "workspace-write" {
			// The permission rules decide which outside paths a tool may use.
			policies = append(policies, permissionRule("tool.use", "external_directory:*", "allow"))
			var seen []string
			for _, root := range append(roots, c.Roots...) {
				names := []string{root}
				if physical, err := filepath.EvalSymlinks(root); err == nil {
					names = append(names, physical)
				}
				for _, name := range names {
					pattern := strings.TrimSuffix(filepath.ToSlash(name), "/") + "/*"
					if !slices.Contains(seen, pattern) {
						seen = append(seen, pattern)
						rules = append(rules, permissionRule("external_directory", pattern, "allow"))
					}
				}
			}
		}
	}
	cfg := fields{
		"automations": false,
		"snapshots":   false,
		"permissions": rules,
		"policies":    policies,
	}
	if len(toolServer) > 0 {
		cfg["mcp"] = fields{"servers": fields{jobToolServerName: fields{
			"type": "local", "command": toolServer, "codemode": false,
			"timeout": fields{"execution": jobToolTimeout.Milliseconds()},
		}}}
	}
	data, err := json.Marshal(cfg)
	return string(data), err
}

// opencodeEnv returns the control variables for one OpenCode process in dir. Sandboxed jobs
// read configuration only from a job-owned directory, so the account's global OpenCode
// configuration (agents, MCP servers, plugins, policies) cannot loosen the job's policies;
// credentials stay in the OpenCode database. Repository configuration is never loaded.
func (r *runner) opencodeEnv(dir string, jobTools bool) ([]string, error) {
	provider, err := opencodeProvider(r.c.Model)
	if err != nil {
		return nil, err
	}
	var roots []string
	if r.c.Sandbox == "workspace-write" {
		if roots, err = r.c.writableMemberRoots(r.root); err != nil {
			return nil, err
		}
	}
	var toolServer []string
	if jobTools {
		exe, args, toolErr := jobToolServer(r.c, r.root, r.dir)
		if toolErr != nil {
			return nil, toolErr
		}
		toolServer = append([]string{exe}, args...)
	}
	cfg, err := r.c.opencodeConfig(provider, roots, toolServer)
	if err != nil {
		return nil, err
	}
	control, err := opencodeConfigEnv(dir, r.dir, r.c.Sandbox)
	return append(control, "OPENCODE_CONFIG_CONTENT="+cfg), err
}

// opencodeIsolation is shared by jobs and metadata queries. OpenCode starts in
// $PWD when set; Go only updates PWD automatically on Unix.
func opencodeIsolation(dir string) []string {
	if abs, err := filepath.Abs(dir); err == nil {
		dir = abs
	}
	return []string{
		"OPENCODE_CONFIG_PROJECT_DISABLE=1", "OPENCODE_DISABLE_PROJECT_CONFIG=1",
		"OPENCODE_FILEWATCHER_DISABLE=1", "OPENCODE_DISABLE_FILEWATCHER=1",
		"OPENCODE_DISABLE_AUTOUPDATE=1", "PWD=" + dir,
	}
}

func opencodeConfigEnv(dir, state, sandbox string) ([]string, error) {
	control := opencodeIsolation(dir)
	if sandbox != dangerFullAccess {
		if err := os.MkdirAll(state, 0700); err != nil {
			return nil, err
		}
		config := filepath.Join(state, "opencode")
		if err := ensurePrivateEngineDir(config); err != nil {
			return nil, err
		}
		control = append(control, "OPENCODE_CONFIG_DIR="+config, "OPENCODE_CONFIG")
	}
	return control, nil
}

// opencodeAPI runs one `opencode api` call for the job with the job's controls, bounded by
// opencodeCallTimeout. Its private server is reaped like a turn's.
func (r *runner) opencodeAPI(args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.baseContext()), opencodeCallTimeout)
	defer cancel()
	control, err := r.opencodeEnv(r.c.Dir, false)
	if err != nil {
		return nil, err
	}
	return r.opencodeAPIContext(ctx, control, args...)
}

// Existing job API calls retain their standalone target. Host model queries use
// opencodeCommandContext with their already-owned server.
func (r *runner) opencodeAPIContext(ctx context.Context, control []string, args ...string) ([]byte, error) {
	return r.opencodeCommandContext(ctx, control, nil, "api", args...)
}

func (r *runner) opencodeCommandContext(ctx context.Context, control, target []string, command string, args ...string) ([]byte, error) {
	if len(target) == 0 {
		target = []string{"--standalone"}
	}
	argv := append([]string{command}, target...)
	cmd := engineCommand("opencode", append(argv, args...)...)
	cmd.Dir = r.c.Dir
	r.c.mark(cmd, r.dir)
	cmd.Env = overrideEnv(cmd.Env, control)
	var stdout bytes.Buffer
	stderr := &queryDiagnosticLog{}
	cmd.Stdout = &stdout
	cmd.Stderr, _ = r.c.secret.output(cmd, stderr)
	_, err := runBoundedCommand(ctx, nil, opencodeCallTimeout, cmd, nil, &r.c)
	if err != nil {
		label := command
		if len(args) > 0 {
			label += " " + args[0]
		}
		if errors.Is(err, errOutputTruncated) || errors.Is(err, errManagedReap) {
			return nil, fmt.Errorf("opencode %s: %w", label, err)
		}
		return nil, fmt.Errorf("opencode %s: %w: %s", label, err, stderr.text())
	}
	return stdout.Bytes(), nil
}

type opencodeTokens struct {
	Input, Output, Reasoning int64
	Cache                    struct{ Read, Write int64 }
}

// counts maps OpenCode tokens onto cx usage: input includes cache reads and writes, cached
// input is cache reads, and output includes reasoning.
func (k opencodeTokens) counts() tokenCounts {
	in := k.Input + k.Cache.Read + k.Cache.Write
	out := k.Output + k.Reasoning
	return tokenCounts{TotalTokens: in + out, InputTokens: in, CachedInputTokens: k.Cache.Read, OutputTokens: out}
}

func (u *tokenCounts) add(v tokenCounts) {
	u.TotalTokens += v.TotalTokens
	u.InputTokens += v.InputTokens
	u.CachedInputTokens += v.CachedInputTokens
	u.OutputTokens += v.OutputTokens
}

type opencodeSession struct {
	ID   string
	Time struct {
		Archived *int64
		Updated  int64
	}
	Tokens opencodeTokens
	Cost   float64
}

// opencodeSessions reads the job's session and all its descendant sessions.
func (r *runner) opencodeSessions(root string) ([]opencodeSession, error) {
	out, err := r.opencodeAPI("session.get", "--param", "sessionID="+root)
	if err != nil {
		return nil, err
	}
	var got struct{ Data opencodeSession }
	if err = json.Unmarshal(out, &got); err != nil || got.Data.ID != root {
		return nil, fmt.Errorf("read OpenCode session %s: %v", root, err)
	}
	sessions := []opencodeSession{got.Data}
	for i := 0; i < len(sessions); i++ {
		args := []string{"session.list", "--param", "parentID=" + sessions[i].ID, "--param", "limit=200"}
		for {
			out, err = r.opencodeAPI(args...)
			if err != nil {
				return nil, err
			}
			var page struct {
				Data   []opencodeSession
				Cursor struct{ Next *string }
			}
			if err = json.Unmarshal(out, &page); err != nil {
				return nil, fmt.Errorf("read OpenCode child sessions: %w", err)
			}
			sessions = append(sessions, page.Data...)
			if len(page.Data) == 0 || page.Cursor.Next == nil || *page.Cursor.Next == "" {
				break
			}
			args = []string{"session.list", "--param", "cursor=" + *page.Cursor.Next, "--param", "limit=200"}
		}
	}
	return sessions, nil
}

// opencodeTotal sums session usage. Session totals include subagent, compaction and title
// calls that `opencode run` does not stream.
func opencodeTotal(sessions []opencodeSession) tokenCounts {
	var total tokenCounts
	cost := 0.0
	for _, s := range sessions {
		total.add(s.Tokens.counts())
		cost += s.Cost
	}
	total.CostUSD = &cost
	return total
}

// archiveOpencodeSessions keeps the job's sessions out of the account's session lists.
func (r *runner) archiveOpencodeSessions(sessions []opencodeSession) {
	for _, s := range sessions {
		if s.Time.Archived != nil {
			continue
		}
		if _, err := r.opencodeAPI("session.update", "--param", "sessionID="+s.ID, "--data", `{"archived":true}`); err != nil {
			_ = r.localEvent("opencode/archive", err.Error())
		}
	}
}

// opencodeEvent is one line of `opencode run --format json` output.
type opencodeEvent struct {
	Error *struct {
		Data          *struct{ Message string }
		Type, Message string
	}
	Type      string
	SessionID string `json:"sessionID"`
	Part      struct {
		Cost      *float64
		Tokens    *opencodeTokens
		MessageID string `json:"messageID"`
		Type      string
		Text      string
		Tool      string
		State     struct {
			Status string
			Input  json.RawMessage
		}
	}
}

func (e opencodeEvent) failure() string {
	switch {
	case e.Error == nil:
		return "OpenCode reported an error"
	case e.Error.Message != "":
		return e.Error.Message
	case e.Error.Data != nil && e.Error.Data.Message != "":
		return e.Error.Data.Message
	case e.Error.Type != "":
		return e.Error.Type
	}
	return "OpenCode reported an error"
}

// opencodeTurns adapts `opencode run --format json` to the per-turn engine.
type opencodeTurns struct {
	usage    tokenCounts
	cost     float64
	text     string
	message  string
	failure  string
	limited  bool
	finished bool
}

func (t *opencodeTurns) reset() { *t = opencodeTurns{} }

func (*opencodeTurns) detaches() bool { return true }

func opencodeTitle(r *runner) string {
	if r.c.Project != "" {
		return "cx " + r.c.Project + "/" + filepath.Base(r.dir)
	}
	return "cx " + filepath.Base(r.dir)
}

func (*opencodeTurns) command(r *runner, input any) (*exec.Cmd, []string, error) {
	raw, err := json.Marshal(input)
	if err != nil {
		return nil, nil, err
	}
	var parts []json.RawMessage
	if err = json.Unmarshal(raw, &parts); err != nil {
		return nil, nil, err
	}
	text, files, err := opencodeMessage(parts)
	if err != nil {
		return nil, nil, err
	}
	cmd := exec.Command("opencode", r.c.opencodeArgs(r.s.Thread, opencodeTitle(r), files)...)
	cmd.Dir = r.c.Dir
	control, err := r.opencodeEnv(cmd.Dir, r.c.JobTools)
	if err != nil {
		return nil, nil, err
	}
	cmd.Stdin = strings.NewReader(text)
	return cmd, control, nil
}

// fork copies the source session's full history into a new archived session.
func (*opencodeTurns) fork(r *runner) (string, error) {
	out, err := r.opencodeAPI("session.fork", "--param", "sessionID="+r.c.ForkThread, "--data", "{}")
	if err != nil {
		return "", err
	}
	var forked struct{ Data struct{ ID string } }
	if err = json.Unmarshal(out, &forked); err != nil || forked.Data.ID == "" {
		return "", fmt.Errorf("OpenCode fork of %s returned no session: %v", r.c.ForkThread, err)
	}
	update, err := json.Marshal(fields{"archived": true, "title": opencodeTitle(r)})
	if err != nil {
		return "", err
	}
	if _, err = r.opencodeAPI("session.update", "--param", "sessionID="+forked.Data.ID, "--data", string(update)); err != nil {
		// The fork exists; only its listing differs.
		_ = r.localEvent("opencode/fork-update", err.Error())
	}
	return forked.Data.ID, nil
}

func (*opencodeTurns) session(e opencodeEvent) string { return e.SessionID }

func (t *opencodeTurns) event(r *runner, e opencodeEvent) error {
	switch e.Type {
	case "text":
		if e.Part.Text == "" {
			return nil
		}
		if e.Part.MessageID != "" && e.Part.MessageID == t.message {
			t.text += "\n\n" + e.Part.Text
		} else {
			t.message, t.text = e.Part.MessageID, e.Part.Text
		}
		return r.engineEvent("item/completed", fields{"item": fields{"type": "agentMessage", "text": e.Part.Text}})
	case "tool_use":
		if e.Part.State.Status == "completed" {
			read, cwd := opencodeReadPaths(e.Part.Tool, e.Part.State.Input)
			r.recordReadPaths(r.s.Turn, cwd, read.paths, read.source)
		}
		return r.localEvent("opencode/tool", r.c.secret.text(e.Part.Tool))
	case "step_finish":
		t.finished = true
		if e.Part.Tokens != nil {
			t.usage.add(e.Part.Tokens.counts())
		}
		if e.Part.Cost != nil {
			t.cost += *e.Part.Cost
		}
	case "error":
		t.failure = e.failure()
		t.limited = rateLimitMessage(t.failure) || e.Error != nil && strings.Contains(strings.ToLower(e.Error.Type), "rate")
	}
	return nil
}

// outcome reads usage from the job's session totals. When they cannot be read, the streamed
// steps of the main session give a partial count.
func (t *opencodeTurns) outcome(r *runner, exitErr error) turnOutcome {
	o := turnOutcome{text: t.text, failed: exitErr != nil || t.failure != "" || !t.finished, rateLimited: t.limited}
	if t.failure != "" {
		o.text = t.failure
	}
	if r.s.Thread != "" {
		sessions, err := r.opencodeSessions(r.s.Thread)
		if err == nil {
			r.archiveOpencodeSessions(sessions)
			total := opencodeTotal(sessions)
			o.total = &total
			return o
		}
		_ = r.localEvent("opencode/usage-partial", err.Error())
	}
	if t.finished {
		usage := t.usage
		cost := t.cost
		usage.CostUSD = &cost
		usage.Partial = true
		o.usage = &usage
	}
	return o
}
