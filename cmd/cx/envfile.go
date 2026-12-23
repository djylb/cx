package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

// hostProfile selects an execution account. EngineHomes maps an engine name to its account
// directory, exported through that engine's home variable (CODEX_HOME, CLAUDE_CONFIG_DIR, ...).
type hostProfile struct {
	EngineHomes map[string]string `json:"engine_homes,omitempty"`
	EnvFile     string            `json:"env_file,omitempty"`
}

// Empty is a valid recorded selection. Only a new submission uses the default.
func (h *hostConfig) profile(name string) (hostProfile, error) {
	p, ok := h.Profiles[name]
	if name != "" && !ok {
		return p, fmt.Errorf("unknown profile %q", name)
	}
	for engine := range p.EngineHomes {
		e, err := lookupEngine(engine)
		if err != nil || engine == "" {
			return p, fmt.Errorf("profile %q: engine_homes: unknown engine %q", name, engine)
		}
		if e.homeEnv == "" {
			return p, fmt.Errorf("profile %q: engine_homes: engine %q has no selectable account directory", name, engine)
		}
	}
	if name == "" {
		p = hostProfile{}
	}
	if p.EnvFile == "" {
		p.EnvFile = h.EnvFile
	}
	return p, nil
}

func selectedProfile(root, name string, useDefault bool) (string, hostProfile, error) {
	h, err := readHostConfig(root)
	if err != nil {
		return "", hostProfile{}, err
	}
	if name == "" && useDefault {
		name = h.DefaultProfile
	}
	p, err := h.profile(name)
	return name, p, err
}

func stateRelative(root, path string) string {
	if path == "" || filepath.IsAbs(path) {
		return path
	}
	return filepath.Join(root, path)
}

func (p hostProfile) accountEnv(root string) []string {
	var env []string
	for _, e := range engines {
		if dir := p.EngineHomes[e.name]; dir != "" {
			env = append(env, e.homeEnv+"="+stateRelative(root, dir))
		}
	}
	return env
}

var envRef = regexp.MustCompile(`\$\{[A-Za-z_][A-Za-z0-9_]*}`)

// readEnvFile is shared by execution and login probes. Missing files are optional;
// values and parse errors must never be included in host observations.
func (p hostProfile) readEnvFile(root, shimmedPath string) (map[string]string, error) {
	if p.EnvFile == "" {
		return nil, nil
	}
	path := stateRelative(root, p.EnvFile)
	info, err := os.Stat(path)
	if err == nil && !info.Mode().IsRegular() {
		return nil, fmt.Errorf("env_file is not a regular file")
	}
	var data []byte
	if err == nil {
		data, err = readSharedFile(path)
	}
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read env_file: %w", err)
	}
	return parseEnvFileWithLookup(string(data), func(name string) string {
		if name == "PATH" {
			return shimmedPath
		}
		return os.Getenv(name)
	})
}

func (p hostProfile) probeEnv(root string) ([]string, error) {
	values, err := p.readEnvFile(root, shimPath(os.Getenv("PATH")))
	if err != nil {
		return nil, err
	}
	env := make([]string, 0, len(values)+len(p.EngineHomes))
	for key, value := range values {
		env = append(env, key+"="+value)
	}
	return overrideEnv(env, p.accountEnv(root)), nil
}

// Engine probes run before loadCredentials has prepared the node process PATH.
// Reuse its shim ordering for executable lookup as well as child environment:
// setting cmd.Env alone does not affect exec.Command's lookup.
func engineExecutable(binary string) (string, error) {
	current := os.Getenv("PATH")
	front := strings.TrimSuffix(shimPath(current), current)
	for _, dir := range filepath.SplitList(front) {
		if dir == "" {
			continue
		}
		if path, err := exec.LookPath(filepath.Join(dir, binary)); err == nil {
			return path, nil
		}
	}
	return exec.LookPath(binary)
}

func engineCommand(binary string, args ...string) *exec.Cmd {
	path, err := engineExecutable(binary)
	if err != nil {
		path = binary // exec.Command retains the normal lookup error on cmd.Err.
	}
	cmd := exec.Command(path, args...)
	cmd.Env = overrideEnv(cmd.Environ(), []string{"PATH=" + shimPath(os.Getenv("PATH"))})
	return cmd
}

func parseEnvFile(data string) (map[string]string, error) {
	return parseEnvFileWithLookup(data, os.Getenv)
}

func parseEnvFileWithLookup(data string, lookup func(string) string) (map[string]string, error) {
	env := map[string]string{}
	for i, line := range strings.Split(data, "\n") {
		line = strings.TrimSuffix(line, "\r")
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		key = commandEnvKey(strings.TrimSpace(key), runtime.GOOS == "windows")
		if !ok || !envName.MatchString(key) || strings.ContainsRune(value, 0) || !utf8.ValidString(value) {
			return nil, fmt.Errorf("invalid env_file assignment on line %d", i+1)
		}
		// Only ${NAME} expands (to a value set earlier in the file, else to the
		// runner's environment), so a file can extend PATH; a bare $ stays literal
		// because env files also carry credentials.
		env[key] = envRef.ReplaceAllStringFunc(value, func(ref string) string {
			name := commandEnvKey(ref[2:len(ref)-1], runtime.GOOS == "windows")
			if v, ok := env[name]; ok {
				return v
			}
			return lookup(name)
		})
	}
	return env, nil
}

func commandEnvKey(key string, windows bool) string {
	if windows {
		switch strings.ToUpper(key) {
		case "PATH":
			return "PATH"
		case "PATHEXT":
			return "PATHEXT"
		}
	}
	return key
}

// The runtime environment is deliberately unexported in config. Only the
// payload gets these values, including when its runner was launched via a mux.
func (r *runner) loadCredentials() error {
	root, err := filepath.Abs(r.root)
	if err != nil {
		return err
	}
	_, p, err := selectedProfile(root, r.s.Profile, false)
	if err != nil {
		return err
	}
	inherited := os.Getenv("PATH")
	path := shimPath(inherited)
	env, err := p.readEnvFile(root, path)
	if err != nil {
		return err
	}
	// Keep runner-internal tool lookups on the existing shim path. Payloads
	// overlay the selected env_file and then any per-job environment.
	if path != inherited {
		r.c.localEnv = append(r.c.localEnv, "PATH="+path)
		_ = os.Setenv("PATH", path)
	}
	if env != nil {
		keys := make([]string, 0, len(env))
		for key, value := range env {
			keys = append(keys, key)
			r.c.localEnv = append(r.c.localEnv, key+"="+value)
		}
		slices.Sort(keys)
		r.c.secret, err = newSecretFilter(env)
		if err != nil {
			return err
		}
		method, _ := json.Marshal("env_file/loaded")
		params, _ := json.Marshal(fields{"keys": keys})
		f, err := openJobFile(filepath.Join(r.dir, "events.jsonl"), jobFileAppend)
		if err != nil {
			return err
		}
		err = r.appendEvent(f, map[string]json.RawMessage{"method": method, "params": params})
		closeErr := f.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
	}
	r.c.localEnv = append(r.c.localEnv, p.accountEnv(root)...)
	return nil
}

func sensitiveKey(key string) bool {
	key = strings.ToUpper(key)
	return strings.HasSuffix(key, "_API_KEY") || strings.Contains(key, "TOKEN") ||
		strings.Contains(key, "SECRET") || strings.Contains(key, "PASSWORD")
}

func warnCredentialKey(key string) {
	diagnosticf("cx: %s looks like a credential; put it in the executor env_file instead\n", key)
}

func warnInputCredentials(data []byte) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	seen := map[string]bool{}
	var scan func(json.Token)
	scan = func(token json.Token) {
		switch token {
		case json.Delim('{'):
			for dec.More() {
				k, _ := dec.Token()
				key, _ := k.(string)
				if sensitiveKey(key) && !seen[key] {
					warnCredentialKey(key)
					seen[key] = true
				}
				value, _ := dec.Token()
				scan(value)
			}
			_, _ = dec.Token()
		case json.Delim('['):
			for dec.More() {
				value, _ := dec.Token()
				scan(value)
			}
			_, _ = dec.Token()
		}
	}
	first, _ := dec.Token()
	scan(first)
}

// The filter handles literal values from env_file in cx-captured output.
// Ordering longer values first also handles values that share a prefix.
type secretFilter struct {
	pattern *regexp.Regexp
	values  []string
}

func newSecretFilter(env map[string]string) (*secretFilter, error) {
	values := make([]string, 0, len(env))
	for _, v := range env {
		if v != "" {
			values = append(values, v)
		}
	}
	if len(values) == 0 {
		return nil, nil
	}
	slices.SortFunc(values, func(a, b string) int { return len(b) - len(a) })
	patterns := make([]string, len(values))
	for i, v := range values {
		patterns[i] = regexp.QuoteMeta(v)
	}
	pattern, err := regexp.Compile(strings.Join(patterns, "|"))
	if err != nil {
		// Regexp diagnostics can quote the pattern, which contains credentials.
		return nil, fmt.Errorf("env_file values exceed filtering capacity")
	}
	return &secretFilter{pattern, values}, nil
}

const hiddenValue = "[REDACTED]"

func (f *secretFilter) text(s string) string {
	if f == nil {
		return s
	}
	return f.pattern.ReplaceAllLiteralString(s, hiddenValue)
}

// jsonOutput filters the captured copy of an app-server payload. Dispatch uses
// the original frame. Only fields carrying display text are eligible.
func (f *secretFilter) jsonOutput(raw json.RawMessage) (json.RawMessage, error) {
	if f == nil || len(raw) == 0 {
		return raw, nil
	}
	var data any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&data); err != nil {
		return nil, fmt.Errorf("invalid agent JSON")
	}
	var redact func(any, bool, bool) any
	redact = func(v any, arguments, changePaths bool) any {
		switch x := v.(type) {
		case string:
			if arguments {
				return f.text(x)
			}
		case map[string]any:
			for k, child := range x {
				if strings.HasSuffix(k, "Id") || strings.HasSuffix(k, "ID") || strings.HasSuffix(k, "_id") {
					continue
				}
				switch strings.ToLower(k) {
				case "id", "jsonrpc", "method", "type", "status", "state", "permissions":
					continue
				case "arguments":
					x[k] = redact(child, true, changePaths)
					continue
				case "changes":
					x[k] = redact(child, arguments, x["type"] == "fileChange")
					continue
				case "path":
					if path, ok := child.(string); ok && changePaths {
						x[k] = f.text(path)
						continue
					}
				case "text":
					if output, ok := child.(string); ok {
						x[k] = f.reportText(output)
						continue
					}
				case "delta", "content", "output", "aggregatedoutput", "stdin", "stdout", "stderr",
					"message", "additionaldetails", "explanation", "step", "diff", "command",
					"patch", "reason", "summary", "question", "header", "description", "detail", "label":
					if output, ok := child.(string); ok {
						x[k] = f.text(output)
						continue
					}
				}
				x[k] = redact(child, arguments, changePaths)
			}
		case []any:
			for i, child := range x {
				x[i] = redact(child, arguments, changePaths)
			}
		}
		return v
	}
	return json.Marshal(redact(data, false, false))
}

// First-line report status is consumed by both the controller and other agents.
func (f *secretFilter) reportText(text string) string {
	if f == nil {
		return text
	}
	first, body, multiline := strings.Cut(text, "\n")
	if reportStatus(first) == "" {
		return f.text(text)
	}
	if multiline {
		return first + "\n" + f.text(body)
	}
	return first
}

type filteredOutput struct {
	dst     io.Writer
	filter  *secretFilter
	pending []byte // under mu
	mu      sync.Mutex
	closed  bool // under mu
}

func (w *filteredOutput) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return len(p), nil
	}
	w.pending = append(w.pending, p...)
	// Hold only a trailing partial match so ordinary output remains live.
	limit := len(w.pending)
	for _, value := range w.filter.values {
		for i := max(0, len(w.pending)-len(value)+1); i < limit; {
			start := bytes.IndexByte(w.pending[i:limit], value[0])
			if start < 0 {
				break
			}
			i += start
			if strings.HasPrefix(value, string(w.pending[i:])) {
				limit = i
				break
			}
			i++
		}
	}
	return len(p), w.flush(limit)
}

func (w *filteredOutput) flush(limit int) error {
	if limit == 0 {
		return nil
	}
	end := 0
	var out bytes.Buffer
	for _, match := range w.filter.pattern.FindAllIndex(w.pending, -1) {
		if match[0] >= limit {
			break
		}
		out.Write(w.pending[end:match[0]])
		out.WriteString(hiddenValue)
		end = match[1]
	}
	limit = max(limit, end)
	out.Write(w.pending[end:limit])
	_, err := w.dst.Write(out.Bytes())
	w.pending = append(w.pending[:0], w.pending[limit:]...)
	return err
}

func (f *secretFilter) output(cmd *exec.Cmd, dst io.Writer) (io.Writer, func() error) {
	if f == nil {
		return dst, func() error { return nil }
	}
	w := &filteredOutput{dst: dst, filter: f}
	// Engine stderr can be inherited after the engine itself exits.
	cmd.WaitDelay = 200 * time.Millisecond
	return w, w.finish
}

func (w *filteredOutput) finish() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closed = true
	return w.flush(len(w.pending))
}

func checkResumeProfile(root, recorded, requested string) error {
	if requested != "" && requested != recorded {
		if _, _, err := selectedProfile(root, requested, false); err != nil {
			return err
		}
		return fmt.Errorf("resume uses the original profile %q", recorded)
	}
	_, _, err := selectedProfile(root, recorded, false)
	return err
}

// shimPath prepends the shim directories of installed version managers (mise, asdf, pyenv, rbenv, rustup) that are not
// already on PATH. Which manager exists is a fixed fact (its directory); versions are resolved by the shims.
func shimPath(current string) string {
	home, err := os.UserHomeDir()
	if err != nil {
		return current
	}
	dirs := []struct{ env, base, sub string }{
		{"MISE_DATA_DIR", ".local/share/mise", "shims"}, {"ASDF_DATA_DIR", ".asdf", "shims"},
		{"PYENV_ROOT", ".pyenv", "shims"}, {"RBENV_ROOT", ".rbenv", "shims"},
		// rustup's proxies (cargo, rustc) resolve the toolchain themselves.
		{"CARGO_HOME", ".cargo", "bin"},
		// The managers' own executables (e.g. `mise exec ...`): mise installs to ~/.local/bin by default.
		{"", ".local", "bin"}, {"ASDF_DIR", ".asdf", "bin"}, {"PYENV_ROOT", ".pyenv", "bin"}, {"RBENV_ROOT", ".rbenv", "bin"},
	}
	if runtime.GOOS == "windows" {
		if local := os.Getenv("LOCALAPPDATA"); local != "" {
			dirs = append(dirs, struct{ env, base, sub string }{"", filepath.Join(local, "mise"), "shims"})
		}
	}
	have := map[string]bool{}
	for _, p := range filepath.SplitList(current) {
		have[p] = true
	}
	var front []string
	for _, d := range dirs {
		base := ""
		if d.env != "" {
			base = os.Getenv(d.env)
		}
		if base == "" {
			base = d.base
			if !filepath.IsAbs(base) {
				base = filepath.Join(home, filepath.FromSlash(base))
			}
		}
		dir := filepath.Join(base, d.sub)
		if fi, err := os.Stat(dir); err == nil && fi.IsDir() && !have[dir] {
			front = append(front, dir)
			have[dir] = true
		}
	}
	if len(front) == 0 {
		return current
	}
	return strings.Join(append(front, current), string(os.PathListSeparator))
}
