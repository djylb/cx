package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"time"
)

// commandCheck asks a node whether a command job can start there.
type commandCheck struct {
	Host, Profile string
	Program       string   `json:",omitempty"` // executable of a direct command
	Shell         string   `json:",omitempty"` // shell of an uploaded script
	Env           []string `json:",omitempty"`
}

type commandCheckResult struct {
	Path   string `json:"path,omitempty"`
	Notice string `json:"notice,omitempty"`
}

// checkNodeCommand applies the lookup that the job's runner applies later.
func checkNodeCommand(root, raw string) error {
	var check commandCheck
	if err := json.Unmarshal([]byte(raw), &check); err != nil {
		return err
	}
	var result commandCheckResult
	if check.Program == "" {
		argv, err := scriptArgv(defaultShell(check.Shell), "script")
		if err != nil {
			return err
		}
		check.Program = argv[0]
	}
	host, err := readHostConfig(root)
	if err != nil {
		return err
	}
	profile, err := host.profile(check.Profile)
	if err != nil {
		return err
	}
	c := config{Host: check.Host, Argv: []string{check.Program}}
	for _, entry := range check.Env {
		if err = addCommandEnv(&c.Env, entry, runtime.GOOS == "windows"); err != nil {
			return err
		}
	}
	if result.Path, err = c.checkCommandPath(root, profile); err != nil {
		return err
	}
	if runtime.GOOS == "windows" {
		if strings.EqualFold(filepath.Base(filepath.Dir(result.Path)), "System32") && strings.EqualFold(filepath.Base(result.Path), "bash.exe") {
			result.Notice = "bash on this host starts WSL, where Windows paths and tools differ; use --script FILE --shell bash for Git Bash"
		}
	}
	return json.NewEncoder(os.Stdout).Encode(result)
}

// preflightCommand rejects a command job that cannot start, before its source
// is packed and sent, and points out what usually goes wrong later.
func preflightCommand(ctx context.Context, h endpoint, host, src string, o ctlOptions, script []byte, def projectDefinition) error {
	argv := o.argv
	check := commandCheck{Host: host, Profile: o.profile, Env: o.env}
	if script != nil {
		argv = nil
		check.Shell = o.shell
	} else {
		if err := checkSourceScript(src, argv, def); err != nil {
			return err
		}
		check.Program = argv[0]
	}
	for _, notice := range commandNotices(h, host, argv, script) {
		diagnosticf("cx: notice: %s\n", notice)
	}
	raw, err := json.Marshal(check)
	if err != nil {
		return err
	}
	r, err := h.call(ctx, 20*time.Second, "check-command", string(raw))
	if script != nil {
		// Unlike a command, a script would start wrongly on a node that ignores it.
		if err != nil {
			return err
		}
		if unknownNodeOperation(r, err) {
			return fmt.Errorf("cx on %s is too old for --script; run cx setup %s first", host, host)
		}
	}
	if err != nil || r.code == missingNodeBinary || unknownNodeOperation(r, err) {
		return nil // The submission itself reports an unreachable or older node.
	}
	if r.code != 0 {
		return r.output()
	}
	var result commandCheckResult
	if json.Unmarshal(r.data, &result) == nil && result.Notice != "" {
		diagnosticf("cx: notice: %s\n", result.Notice)
	}
	return nil
}

// checkSourceScript rejects "SHELL FILE" when FILE is not part of the source
// that the job receives.
func checkSourceScript(src string, argv []string, def projectDefinition) error {
	if len(argv) < 2 || argv[1] == "" || strings.HasPrefix(argv[1], "-") || filepath.IsAbs(argv[1]) || strings.HasPrefix(argv[1], "/") {
		return nil
	}
	shell := strings.TrimSuffix(strings.ToLower(filepath.Base(argv[0])), ".exe")
	if ext, err := scriptExtension(shell); err != nil || ext != ".sh" {
		return nil
	}
	path := filepath.Join(src, filepath.FromSlash(argv[1]))
	advice := "; send it with --script FILE instead"
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("%s does not exist in %s", argv[1], src)
	}
	within := func(root string) bool {
		rel, err := filepath.Rel(root, path)
		return err == nil && filepath.IsLocal(rel)
	}
	if within(src) || slices.ContainsFunc(def.Repositories, func(r projectRepository) bool { return within(r.Path) }) {
		return nil
	}
	return fmt.Errorf("%s is outside %s, so the job does not receive it%s", argv[1], src, advice)
}

var (
	absolutePath = regexp.MustCompile("(?:[A-Za-z]:)?/[^\\s'\"`;|&<>()$*?\\\\]+")
	// Output that reaches the job's log only when the step ends, or never.
	hiddenOutput = regexp.MustCompile(`\|\s*tail\b|(?:^|[^&\d])&>>?\s*[^\s&]+|\*>\s*\S+|>>?\s*[^\s&|;]+\s+2>&1`)
)

// commandNotices names likely mistakes in a command without rejecting it.
func commandNotices(h endpoint, host string, argv []string, script []byte) []string {
	text := strings.Join(argv, " ")
	if script != nil {
		text = string(script)
	}
	var notices []string
	if h.SSH != "" {
		if path := controllerPath(text); path != "" {
			notices = append(notices, fmt.Sprintf("%s is a path on this machine; the job on %s cannot read it unless it also exists there", path, host))
		}
	}
	for _, match := range hiddenOutput.FindAllString(text, -1) {
		if !strings.Contains(match, "/dev/null") && !strings.Contains(match, "$null") {
			notices = append(notices, fmt.Sprintf("%q holds output back, so cx tail shows no progress meanwhile; cx keeps the full log, so print everything and read the end with cx result", strings.TrimSpace(match)))
			break
		}
	}
	return notices
}

// controllerPath returns the first path in text that exists below this user's
// home or a temporary directory of this machine.
func controllerPath(text string) string {
	roots := []string{"/private/tmp", "/private/var/folders", "/var/folders", os.TempDir()}
	if home, err := os.UserHomeDir(); err == nil {
		roots = append(roots, home)
	}
	for _, path := range absolutePath.FindAllString(filepath.ToSlash(text), -1) {
		if !slices.ContainsFunc(roots, func(root string) bool {
			return root != "" && strings.HasPrefix(path, strings.TrimSuffix(filepath.ToSlash(root), "/")+"/")
		}) {
			continue
		}
		if _, err := os.Stat(path); err == nil {
			return path
		}
	}
	return ""
}
