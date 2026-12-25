package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

const shellNames = "sh, bash, zsh, pwsh, powershell or cmd"

// scriptExtension names an uploaded script so its interpreter accepts it.
func scriptExtension(shell string) (string, error) {
	switch shell {
	case "pwsh", "powershell":
		return ".ps1", nil
	case "cmd":
		return ".cmd", nil
	case "sh", "bash", "zsh":
		return ".sh", nil
	}
	return "", errors.New("shell must be " + shellNames)
}

// scriptShell returns the shell to run a script with: the requested one, the
// one its #! line names, or "" for the execution host's default.
func scriptShell(requested string, script []byte) (string, error) {
	if len(script) == 0 {
		return "", errors.New("the script is empty")
	}
	if requested != "" {
		_, err := scriptExtension(requested)
		return requested, err
	}
	line, _, _ := strings.Cut(string(script[:min(len(script), 256)]), "\n")
	if interpreter, ok := strings.CutPrefix(line, "#!"); ok {
		for word := range strings.FieldsSeq(interpreter) {
			name := filepath.Base(word)
			if name == "env" || strings.HasPrefix(word, "-") {
				continue
			}
			if _, err := scriptExtension(name); err != nil {
				return "", fmt.Errorf("the script's #! line names %s, not a shell; run it with -- %s FILE, or choose a shell with --shell", name, name)
			}
			return name, nil
		}
	}
	return "", nil
}

func defaultShell(shell string) string {
	if shell == "" {
		shell = "sh"
		if runtime.GOOS == "windows" {
			shell = "powershell"
		}
	}
	return shell
}

// scriptArgv runs the script at path with shell on this host.
func scriptArgv(shell, path string) ([]string, error) {
	switch shell {
	case "powershell", "pwsh":
		script := "& " + psQuote(path) + "; if (!$?) {if ($LASTEXITCODE) {exit $LASTEXITCODE}; exit 1}"
		return append([]string{shell}, psArgs(script)...), nil
	case "cmd":
		return []string{shell, "/d", "/c", path}, nil
	}
	if runtime.GOOS != "windows" {
		return []string{shell, path}, nil
	}
	program := gitShell(shell, jobSearchPath())
	if program == "" {
		return nil, fmt.Errorf("no Git for Windows %s on this host; use --shell pwsh or powershell, or a Linux host", shell)
	}
	return []string{program, filepath.ToSlash(path)}, nil
}

func jobSearchPath() string { return shimPath(os.Getenv("PATH")) }

// gitShell finds a POSIX shell of Git for Windows. The bash.exe that Windows
// puts on PATH starts WSL instead, where the job's paths and tools differ.
func gitShell(shell, path string) string {
	git, _ := lookupJobPath("git", path, os.Getenv("PATHEXT"))
	if git == "" {
		return ""
	}
	dir := filepath.Dir(git)
	for range 3 { // git.exe is in cmd, bin or mingw64/bin
		dir = filepath.Dir(dir)
		candidate := filepath.Join(dir, "bin", shell+".exe")
		if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
			return candidate
		}
	}
	return ""
}

// jobShells lists the shells that scripts can use on this host.
func jobShells() map[string]string {
	shells := map[string]string{}
	path := jobSearchPath()
	for _, shell := range []string{"sh", "bash", "zsh", "pwsh", "powershell", "cmd"} {
		var found string
		if ext, _ := scriptExtension(shell); ext == ".sh" && runtime.GOOS == "windows" {
			found = gitShell(shell, path)
		} else {
			found, _ = lookupJobPath(shell, path, os.Getenv("PATHEXT"))
		}
		if found != "" {
			shells[shell] = found
		}
	}
	return shells
}
