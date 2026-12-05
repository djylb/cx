package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestCommandPrivilegeEvidence(t *testing.T) {
	yes, no := true, false
	for _, tc := range []struct {
		evidence commandPrivilege
		passed   bool
		reason   string
	}{
		{commandPrivilege{}, true, ""},
		{commandPrivilege{WindowsElevationError: "test query error"}, true, ""},
		{commandPrivilege{RequiredCapability: windowsElevated, WindowsElevated: &yes}, true, ""},
		{commandPrivilege{RequiredCapability: windowsElevated, WindowsElevated: &no}, false, "not elevated"},
		{commandPrivilege{RequiredCapability: windowsElevated, WindowsElevationError: "GetTokenInformation: denied"}, false, "GetTokenInformation: denied"},
		{commandPrivilege{RequiredCapability: windowsElevated}, false, "no token elevation measurement"},
	} {
		err := tc.evidence.checkRequiredCapability()
		if (err == nil) != tc.passed || err != nil && !strings.Contains(err.Error(), tc.reason) {
			t.Fatalf("%+v: %v", tc.evidence, err)
		}
		if tc.evidence.matchesRequirement(windowsElevated) != (tc.passed && tc.evidence.RequiredCapability == windowsElevated) {
			t.Fatalf("unexpected reuse decision for %+v", tc.evidence)
		}
	}
}

func TestCommandPrivilegeCLI(t *testing.T) {
	f := newControllerFixture(t)
	src := filepath.Join(f.home, "repo")
	snapWriteTest(t, filepath.Join(src, "baseline"), "base")
	cliOutput(t, 0, nil, "git", "-C", src, "init", "-q")
	marker := filepath.Join(f.home, "payload-ran")
	args := []string{"exec", "local", "--cwd", src, "--wait", "--tag", "ordinary", "--", "sh", "-c", `echo ran > "$1"`, "sh", marker}
	cliOutput(t, 0, nil, f.cx, args...)
	if err := os.Remove(marker); err != nil {
		t.Fatal(err)
	}
	required := append([]string{"exec", "local", "--require", windowsElevated, "--reuse", "--cwd", src, "--wait", "--tag", "required"}, args[7:]...)
	if out := cliOutput(t, 1, nil, f.cx, required...); !strings.Contains(string(out), "execution platform is "+runtime.GOOS) {
		t.Fatalf("missing preflight outcome: %s", out)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("denied payload ran: %v", err)
	}
	cliOutput(t, 2, nil, f.cx, "exec", "local", "--require", "unknown", "--", "true")
	cliOutput(t, 2, nil, f.cx, "run", "local", src, "agent", filepath.Join(src, "baseline"), "--require", windowsElevated)
	cliOutput(t, 0, nil, f.cx, "run", "local", src, "snapshot", "--cmd", "--sync", "--require", windowsElevated, "--", "sh", "-c", `echo ran > "$1"`, "sh", marker)
	cliOutput(t, 1, nil, f.cx, "wait", "p/snapshot", "--timeout", "10s")
	for _, id := range []string{"p/required", "p/snapshot"} {
		var s status
		data := cliOutput(t, 0, nil, f.cx, "status", id)
		if err := json.Unmarshal(data, &s); err != nil || s.State != "failed" || s.RequiredCapability != windowsElevated || s.WindowsElevated != nil || !strings.Contains(s.Error, "execution platform is "+runtime.GOOS) || s.ExitCode != nil {
			t.Fatalf("%s status: %s (%v)", id, data, err)
		}
		data = cliOutput(t, 1, nil, f.cx, "result", id, "--wait", "--timeout", "10s", "--json", "--exit-code")
		var result resultOutput
		if err := json.Unmarshal(data, &result); err != nil || result.RequiredCapability != s.RequiredCapability || result.WindowsElevationError != s.WindowsElevationError || result.ExitCode != nil {
			t.Fatalf("%s result: %s (%v)", id, data, err)
		}
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("snapshot payload ran: %v", err)
	}
}
