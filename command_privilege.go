package main

import (
	"errors"
	"fmt"
	"io"
	"runtime"
)

const windowsElevated = "windows-elevated"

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
		return errors.New("windows-elevated required but the command runner has no token elevation measurement")
	}
	if !*p.WindowsElevated {
		return errors.New("windows-elevated required but the command runner's Windows process token is not elevated")
	}
	return nil
}

func (p commandPrivilege) matchesRequirement(want commandRequirement) bool {
	return p.RequiredCapability == want && p.checkRequiredCapability() == nil
}

func (r *runner) checkCommandPrivilege(out io.Writer) error {
	if runtime.GOOS != "windows" && r.c.RequiredCapability == "" {
		return nil
	}
	// _command runs after the Windows mux/scheduled-session handoff. Its
	// payload uses CreateProcess with this process's primary token.
	r.s.commandPrivilege = commandPrivilege{RequiredCapability: r.c.RequiredCapability}
	elevated, err := commandTokenElevated()
	detail := ""
	if err != nil {
		r.s.WindowsElevationError = err.Error()
		detail = r.s.WindowsElevationError
	} else {
		r.s.WindowsElevated = &elevated
		detail = fmt.Sprintf("windows_elevated=%t", elevated)
	}
	if err = r.note("command/token", detail); err != nil {
		return err
	}
	if err = r.s.checkRequiredCapability(); err != nil {
		_, writeErr := fmt.Fprintln(out, "cx:", err)
		return errors.Join(err, writeErr)
	}
	return r.save()
}
