package main

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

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
