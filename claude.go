package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
)

type claudeEvent struct {
	Usage         *claudeUsage     `json:"usage"`
	APIStatus     *int             `json:"api_error_status"`
	RateLimitInfo *claudeRateLimit `json:"rate_limit_info"`
	Type, Result  string
	Subtype       string `json:"subtype"`
	Session       string `json:"session_id"`
	Message       claudeMessage
	Failed        bool `json:"is_error"`
}

// claudeMessage is the assistant/user message of a stream-json event. Some event
// types (for example system notices) carry message as a plain string; those have no
// content blocks, so any non-object value decodes to an empty message.
type claudeMessage struct {
	Content []struct {
		Type, Text, Name, ID string
		Input                json.RawMessage
		ToolUseID            string `json:"tool_use_id"`
		IsError              bool   `json:"is_error"`
	}
}

func (m *claudeMessage) UnmarshalJSON(b []byte) error {
	if t := bytes.TrimSpace(b); len(t) == 0 || t[0] != '{' {
		*m = claudeMessage{}
		return nil
	}
	type plain claudeMessage
	return json.Unmarshal(b, (*plain)(m))
}

type claudeUsage struct {
	Input         int64 `json:"input_tokens"`
	CacheCreation int64 `json:"cache_creation_input_tokens"`
	CacheRead     int64 `json:"cache_read_input_tokens"`
	Output        int64 `json:"output_tokens"`
}

// claudeRateLimit is the rate_limit_event payload of the stream-json output.
type claudeRateLimit struct {
	ResetsAt    *int64   `json:"resetsAt"`
	Utilization *float64 `json:"utilization"`
	Status      string   `json:"status"`
}

// claudeRateLimited recognises a usage or rate limit failure in a Claude result.
func claudeRateLimited(e claudeEvent) bool {
	if e.APIStatus != nil && *e.APIStatus == 429 {
		return true
	}
	return rateLimitMessage(e.Result)
}

func (l claudeRateLimit) snapshot() rateLimitSnapshot {
	s := rateLimitSnapshot{LimitID: "claude"}
	switch {
	case l.Status == "rejected":
		s.Primary = &rateLimitReading{ResetsAt: l.ResetsAt, UsedPercent: 100}
	case l.Utilization != nil:
		pct := *l.Utilization
		if pct <= 1 {
			pct *= 100
		}
		s.Primary = &rateLimitReading{ResetsAt: l.ResetsAt, UsedPercent: int(math.Round(pct))}
	}
	return s
}

// claudeArgs maps the job's sandbox, network, roots, effort and tools onto Claude CLI flags.
// mcpConfig names the job-tool server configuration, or is empty without job tools.
func (c *config) claudeArgs(session, mcpConfig string, scoped bool, roots ...string) []string {
	args := []string{"-p", "--output-format", "stream-json", "--input-format", "stream-json", "--verbose"}
	if session != "" {
		args = append(args, "--resume", session)
	}
	if c.Model != "" {
		args = append(args, "--model", c.Model)
	}
	if c.Effort != "" {
		args = append(args, "--effort", c.Effort)
	}
	tools := []string{"Read", "Glob", "Grep"}
	allowed := slices.Clone(tools)
	if c.Sandbox == "workspace-write" || c.Sandbox == dangerFullAccess {
		tools = append(tools, "Edit", "Write", "Bash")
		allowed = append(allowed, "Bash")
	}
	roots = append(roots, c.Roots...)
	if scoped {
		// Keep the implicit working-directory grant in the job's scratch space.
		// File grants go through settings because --add-dir takes directories.
		edits := make([]string, 0, len(roots))
		escapeGlob := strings.NewReplacer(`\`, `\\`, "*", `\*`, "?", `\?`, "[", `\[`)
		for _, root := range roots {
			info, statErr := os.Stat(root)
			pattern := "//" + escapeGlob.Replace(strings.TrimPrefix(filepath.ToSlash(root), "/"))
			if statErr == nil && info.IsDir() {
				args = append(args, "--add-dir", root)
				pattern += "/**"
			}
			edits = append(edits, "Edit("+pattern+")")
		}
		settings, _ := json.Marshal(fields{
			"permissions": fields{"allow": edits},
			"sandbox": fields{
				"enabled": true, "failIfUnavailable": true, "allowUnsandboxedCommands": false,
				"filesystem": fields{"allowWrite": roots},
			},
		})
		args = append(args, "--setting-sources", "", "--settings", string(settings),
			"--append-system-prompt", fmt.Sprintf("The snapshot working directory is %q. Use that path to read the snapshot and run project commands.", c.Dir))
	} else if c.Sandbox == "workspace-write" || c.Sandbox == dangerFullAccess {
		allowed = append(allowed, "Edit(./**)", "Write(./**)")
		for _, root := range roots {
			args = append(args, "--add-dir", root)
			pattern := "//" + strings.TrimPrefix(filepath.ToSlash(root), "/") + "/**"
			allowed = append(allowed, "Edit("+pattern+")", "Write("+pattern+")")
		}
	}
	if c.Network || c.WebSearch {
		tools = append(tools, "WebFetch")
		allowed = append(allowed, "WebFetch")
	}
	if c.WebSearch {
		tools = append(tools, "WebSearch")
		allowed = append(allowed, "WebSearch")
	}
	if mcpConfig != "" {
		args = append(args, "--mcp-config", mcpConfig)
		allowed = append(allowed, "mcp__"+jobToolServerName)
	}
	if c.Sandbox == dangerFullAccess {
		args = append(args, "--permission-mode", "bypassPermissions")
	} else {
		args = append(args, "--restricted", "--strict-mcp-config", "--permission-mode", "dontAsk", "--tools", strings.Join(tools, ","))
	}
	return append(args, "--allowedTools", strings.Join(allowed, ","))
}

// writeClaudeToolConfig writes the job-tool MCP server definition for --mcp-config.
func (r *runner) writeClaudeToolConfig() (string, error) {
	exe, args, err := jobToolServer(r.c, r.root, r.dir)
	if err != nil {
		return "", err
	}

	cfg := fields{"mcpServers": fields{jobToolServerName: fields{"type": "stdio", "command": exe, "args": args}}}
	data, err := json.Marshal(cfg)
	if err != nil {
		return "", err
	}
	path := filepath.Join(r.dir, "blobs", snapSum(data)+".json")
	return path, snapImmutable(path, data)
}

// Claude API image limits. cx reports violations instead of resizing or recompressing.
const (
	claudeMaxImageBytes  = 5 * 1024 * 1024
	claudeMaxImageSide   = 8000
	claudeMaxImagesTotal = 100
)

// claudeUserMessage converts cx input parts into one stream-json user message.
func claudeUserMessage(input any) ([]byte, error) {
	raw, err := json.Marshal(input)
	if err != nil {
		return nil, err
	}
	var parts []json.RawMessage
	if err = json.Unmarshal(raw, &parts); err != nil {
		return nil, err
	}
	content, err := claudeContent(parts)
	if err != nil {
		return nil, err
	}
	return json.Marshal(fields{"type": "user", "message": fields{"role": "user", "content": content}})
}

// claudeContent maps cx input parts to Claude content blocks:
// text → text; localImage{path} → base64 image; image{url} → base64 (data: URL) or url source.
func claudeContent(parts []json.RawMessage) ([]fields, error) {
	var content []fields
	images := 0
	for _, raw := range parts {
		var p struct{ Type, Text, Path, URL string }
		if err := json.Unmarshal(raw, &p); err != nil {
			return nil, err
		}
		switch p.Type {
		case "text":
			content = append(content, fields{"type": "text", "text": p.Text})
			continue
		case "localImage":
			data, err := readSharedFile(p.Path)
			if err != nil {
				return nil, err
			}
			block, err := claudeImageBlock(filepath.Base(p.Path), data)
			if err != nil {
				return nil, err
			}
			content = append(content, block)
		case "image":
			block, err := claudeURLImage(p.URL)
			if err != nil {
				return nil, err
			}
			content = append(content, block)
		default:
			return nil, fmt.Errorf("input type %q not supported by engine claude", p.Type)
		}
		if images++; images > claudeMaxImagesTotal {
			return nil, fmt.Errorf("more than %d images in one message exceeds the Claude API limit", claudeMaxImagesTotal)
		}
	}
	if len(content) == 0 {
		return nil, errors.New("empty input")
	}
	return content, nil
}

func claudeImageBlock(name string, data []byte) (fields, error) {
	if len(data) > claudeMaxImageBytes {
		return nil, fmt.Errorf("image %s is %d bytes; the Claude API limit is %d bytes (5 MB)", name, len(data), claudeMaxImageBytes)
	}
	media, err := sniffImage(data)
	if err != nil {
		return nil, fmt.Errorf("image %s: %w", name, err)
	}
	if w, h, ok := imageSize(data); ok && (w > claudeMaxImageSide || h > claudeMaxImageSide) {
		return nil, fmt.Errorf("image %s is %dx%d pixels; the Claude API limit is %d pixels per side", name, w, h, claudeMaxImageSide)
	}
	return fields{"type": "image", "source": fields{"type": "base64", "media_type": media, "data": base64.StdEncoding.EncodeToString(data)}}, nil
}

func claudeURLImage(url string) (fields, error) {
	if rest, ok := strings.CutPrefix(url, "data:"); ok {
		meta, payload, found := strings.Cut(rest, ",")
		if !found || !strings.HasSuffix(meta, ";base64") {
			return nil, errors.New("image data URL must be base64 encoded")
		}
		data, err := base64.StdEncoding.DecodeString(payload)
		if err != nil {
			return nil, fmt.Errorf("image data URL: %w", err)
		}
		return claudeImageBlock("data URL", data)
	}
	//goland:noinspection HttpUrlsUsage // Remote image URLs are passed through as given.
	if strings.HasPrefix(url, "https://") || strings.HasPrefix(url, "http://") {
		return fields{"type": "image", "source": fields{"type": "url", "url": url}}, nil
	}
	return nil, fmt.Errorf("unsupported image URL %q", url)
}

// claudeTurns adapts Claude Code's stream-json print mode to the per-turn engine.
type claudeTurns struct {
	readTools map[string]toolRead
	result    *claudeEvent
}

func (t *claudeTurns) reset() { *t = claudeTurns{} }

func (*claudeTurns) command(r *runner, input any) (*exec.Cmd, []string, error) {
	data, err := claudeUserMessage(input)
	if err != nil {
		return nil, nil, err
	}
	var roots []string
	scoped := false
	if r.c.Sandbox == "workspace-write" || r.c.Sandbox == dangerFullAccess {
		checkout, findErr := findSnapshotCheckout(r.root, r.c.Dir)
		if findErr != nil {
			return nil, nil, findErr
		}
		scoped = r.c.usesScopedWritePolicy(checkout)
		roots, err = r.c.checkoutWriteRoots(checkout)
		if err != nil {
			return nil, nil, err
		}
	}
	var toolConfig string
	if r.c.JobTools {
		if toolConfig, err = r.writeClaudeToolConfig(); err != nil {
			return nil, nil, err
		}
	}
	cmd := exec.Command("claude", r.c.claudeArgs(r.s.Thread, toolConfig, scoped, roots...)...)
	cmd.Env = append(cmd.Environ(), fmt.Sprintf("MCP_TOOL_TIMEOUT=%d", jobToolTimeout.Milliseconds()))
	cmd.Dir = r.c.Dir
	if scoped {
		tmp, err := jobTempLink(r.dir)
		if err != nil {
			return nil, nil, err
		}
		if tmp == "" {
			tmp = filepath.Join(r.dir, jobTempDir)
		}
		cmd.Dir = tmp
		cmd.Env = append(cmd.Env, "CLAUDE_CODE_TMPDIR="+cmd.Dir)
	}
	cmd.Stdin = bytes.NewReader(append(data, '\n'))
	return cmd, nil, nil
}

func (*claudeTurns) session(e claudeEvent) string { return e.Session }

// Claude has no fork capability, so jobs never ask it to fork.
func (*claudeTurns) fork(*runner) (string, error) {
	return "", errors.New("fork not supported by engine claude")
}

func (*claudeTurns) detaches() bool { return false }

func (t *claudeTurns) event(r *runner, e claudeEvent) error {
	switch e.Type {
	case "assistant":
		for _, block := range e.Message.Content {
			r.firstTurnWithoutActivity = false
			switch block.Type {
			case "text":
				if err := r.engineEvent("item/completed", fields{"item": fields{"type": "agentMessage", "text": block.Text}}); err != nil {
					return err
				}
			case "tool_use":
				read := claudeReadPaths(block.Name, block.Input)
				if block.ID != "" && len(read.paths) != 0 {
					if t.readTools == nil {
						t.readTools = make(map[string]toolRead)
					}
					t.readTools[block.ID] = read
				}
				if err := r.localEvent("claude/tool", r.c.secret.text(block.Name)); err != nil {
					return err
				}
			}
		}
	case "user":
		for _, block := range e.Message.Content {
			if block.Type == "tool_result" {
				r.firstTurnWithoutActivity = false
				if !block.IsError {
					read := t.readTools[block.ToolUseID]
					r.recordReadPaths(r.s.Turn, r.c.Dir, read.paths, read.source)
				}
				delete(t.readTools, block.ToolUseID)
			}
		}
	case "result":
		t.result = &e
	case "rate_limit_event":
		if e.RateLimitInfo != nil {
			r.s.update(e.RateLimitInfo.snapshot())
		}
	}
	return nil
}

func (t *claudeTurns) outcome(_ *runner, exitErr error) turnOutcome {
	if t.result == nil {
		return turnOutcome{failed: true}
	}
	o := turnOutcome{text: t.result.Result, failed: exitErr != nil || t.result.Failed, rateLimited: claudeRateLimited(*t.result)}
	if t.result.Usage != nil {
		counts := t.result.Usage.counts()
		o.usage = &counts
	}
	return o
}
