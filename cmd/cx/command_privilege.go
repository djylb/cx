package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

const windowsElevated = "windows-elevated"
const elevatedSetup = "see docs/agent-install.md#configure-an-elevated-windows-session"

type commandRequirement string

func (c *commandRequirement) set(value string) error {
	if value != windowsElevated {
		return fmt.Errorf("unsupported command capability %q (expected %s)", value, windowsElevated)
	}
	*c = commandRequirement(value)
	return nil
}

type commandPrivilege struct {
	WindowsElevated       *bool              `json:"windows_elevated,omitempty"`
	WindowsElevationError string             `json:"windows_elevation_error,omitempty"`
	RequiredCapability    commandRequirement `json:"required_capability,omitempty"`
}

func (p commandPrivilege) checkRequiredCapability() error {
	if p.RequiredCapability == "" {
		return nil
	}
	if p.RequiredCapability != windowsElevated {
		return fmt.Errorf("unknown required command capability %q", p.RequiredCapability)
	}
	if p.WindowsElevationError != "" {
		return fmt.Errorf("required capability %s unavailable: %s", windowsElevated, p.WindowsElevationError)
	}
	if p.WindowsElevated == nil {
		return errors.New("windows-elevated required but the worker has no token elevation measurement")
	}
	if !*p.WindowsElevated {
		return errors.New("windows-elevated required but the worker's Windows process token is not elevated")
	}
	return nil
}

func (p commandPrivilege) matchesRequirement(want commandRequirement) bool {
	return p.RequiredCapability == want && p.checkRequiredCapability() == nil
}

func elevatedMuxWindow(root, name string, required commandRequirement) (*muxWindow, error) {
	if required != windowsElevated || runtime.GOOS != "windows" {
		return nil, fmt.Errorf("--require %s is unavailable on %s", required, runtime.GOOS)
	}
	cfg, err := readHostConfig(root)
	if err != nil {
		return nil, err
	}
	if cfg.ElevatedMuxSocket == "" || cfg.ElevatedMuxSession == "" {
		return nil, fmt.Errorf("--require windows-elevated needs elevated_mux_socket and elevated_mux_session; %s", elevatedSetup)
	}
	for _, id := range []string{cfg.ElevatedMuxSocket, cfg.ElevatedMuxSession} {
		if _, nameErr := jobPath("", id); nameErr != nil {
			return nil, fmt.Errorf("invalid elevated psmux socket or session %q; %s", id, elevatedSetup)
		}
	}
	_, ordinary := psmuxSettings(root)
	if strings.EqualFold(cfg.ElevatedMuxSocket, ordinary) {
		return nil, fmt.Errorf("elevated_mux_socket must differ from the ordinary psmux socket; %s", elevatedSetup)
	}
	elevated, err := commandTokenElevated()
	if err != nil {
		return nil, fmt.Errorf("verify Windows launcher elevation: %w", err)
	}
	if !elevated {
		return nil, fmt.Errorf("the Windows dispatcher must already be elevated to access the administrator psmux session; %s", elevatedSetup)
	}
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		return nil, err
	}
	install := filepath.Dir(root)
	dataDir := filepath.Join(install, ".elevated-psmux")
	if !filepath.IsAbs(cfg.Psmux) {
		return nil, fmt.Errorf("configure an absolute psmux executable path inside the elevated installation directory; %s", elevatedSetup)
	}
	exe, err := os.Executable()
	if err != nil {
		return nil, err
	}
	for _, path := range []string{install, root, dataDir, cfg.Psmux, exe} {
		physical, err := filepath.EvalSymlinks(path)
		if err != nil {
			return nil, fmt.Errorf("verify elevated path %s: %w", path, err)
		}
		if !snapWithin(install, physical) || !strings.EqualFold(physical, filepath.Clean(path)) {
			return nil, fmt.Errorf("elevated path must be inside the administrator installation directory without redirects: %s; %s", path, elevatedSetup)
		}
		if err := checkAdministratorPath(physical); err != nil {
			return nil, fmt.Errorf("verify elevated path %s: %w; %s", path, err, elevatedSetup)
		}
	}
	return &muxWindow{Program: cfg.Psmux, Socket: cfg.ElevatedMuxSocket, Session: cfg.ElevatedMuxSession, Name: name, DataDir: dataDir}, nil
}

func (r *runner) observeWorkerPrivilege() string {
	r.s.commandPrivilege = commandPrivilege{RequiredCapability: r.c.RequiredCapability}
	elevated, err := commandTokenElevated()
	if err != nil {
		r.s.WindowsElevationError = err.Error()
		return r.s.WindowsElevationError
	}
	r.s.WindowsElevated = &elevated
	return fmt.Sprintf("windows_elevated=%t", elevated)
}

func (r *runner) checkCommandPrivilege(out io.Writer) error {
	if runtime.GOOS != "windows" && r.c.RequiredCapability == "" {
		return nil
	}
	if err := r.note("command/token", r.observeWorkerPrivilege()); err != nil {
		return err
	}
	if err := r.s.checkRequiredCapability(); err != nil {
		_, writeErr := fmt.Fprintln(out, "cx:", err)
		return errors.Join(err, writeErr)
	}
	return r.save()
}
