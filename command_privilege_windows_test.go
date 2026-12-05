package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestWindowsElevationRequiresConfiguredMux(t *testing.T) {
	h := commands(t)
	t.Setenv("USERPROFILE", t.TempDir())
	t.Setenv("CX_HOME", t.TempDir())
	got := h.cli(1, "check-worker-capability", windowsElevated)
	if !strings.Contains(got, "elevated_mux_socket and elevated_mux_session") || !strings.Contains(got, elevatedSetup) {
		t.Fatal(got)
	}
	got = h.cli(1, "submit-command", "p/required-command", h.work, "--require", windowsElevated,
		"--", h.exe, "fixture-command", "windows-token")
	if !strings.Contains(got, "elevated_mux_socket and elevated_mux_session") || !strings.Contains(got, elevatedSetup) {
		t.Fatal(got)
	}
	req, err := json.Marshal(jobSubmission{ID: "p/required-agent", Source: h.work, Prompt: "task",
		Options: []string{"--require", windowsElevated}, RequiredCapability: windowsElevated})
	if err != nil {
		t.Fatal(err)
	}
	if err := startNodeJob(h.ctx, string(req)); err == nil || !strings.Contains(err.Error(), elevatedSetup) {
		t.Fatalf("agent preflight = %v", err)
	}
	prompt := filepath.Join(h.work, "prompt.txt")
	snapWriteTest(t, prompt, "task")
	_, diag := cliStreams(t, 1, nil, h.exe, "fixture-controller", "run", "local", h.work, "required-inplace", prompt,
		"--project", "p", "--inplace", "--sync", "--no-session", "--require", windowsElevated)
	if !strings.Contains(diag, "elevated_mux_socket and elevated_mux_session") || !strings.Contains(diag, elevatedSetup) {
		t.Fatal(diag)
	}
	for _, id := range []string{"required-command", "required-agent", "required-inplace"} {
		if _, err := os.Stat(filepath.Join(h.root, "p", id, "state")); !os.IsNotExist(err) {
			t.Fatalf("%s registered without elevation configuration: %v", id, err)
		}
	}
}

func TestWindowsCommandPrivilegeMatchesPayload(t *testing.T) {
	h := commands(t)
	for _, id := range []string{"observed", "required"} {
		var opts []string
		if id == "required" {
			opts = []string{"--require", windowsElevated}
		}
		h.start(id, opts, "windows-token")
		s, err := awaitFixtureStatus(h.ctx, filepath.Join(h.root, "p", id), func(s status) bool { return s.final })
		if err != nil {
			t.Fatal(err)
		}
		out, err := os.ReadFile(filepath.Join(h.root, "p", id, "output.log"))
		if err != nil {
			t.Fatal(err)
		}
		if s.WindowsElevated == nil {
			t.Fatalf("worker failed to measure its token: %+v", s)
		}
		if id == "observed" || *s.WindowsElevated {
			if s.State != "done" || s.ExitCode == nil || *s.ExitCode != 0 || strings.TrimSpace(string(out)) != strconv.FormatBool(*s.WindowsElevated) {
				t.Fatalf("worker and child disagree: %+v output=%q", s, out)
			}
		} else if s.State != "failed" || s.ExitCode != nil || !strings.Contains(string(out), "not elevated") {
			t.Fatalf("required payload started: %+v output=%q", s, out)
		}
	}
}
