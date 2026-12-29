package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestControllerRetryUntouchedFirstFailure(t *testing.T) {
	for _, tc := range []struct {
		engine, activity string
	}{
		{"codex", "none"}, {"codex", "edit"}, {"codex", "ignored-edit"}, {"codex", "command"},
		{"codex", "read"}, {"codex", "diff"}, {"codex", "plan"},
		{"claude", "none"}, {"claude", "tool"}, {"opencode", "none"}, {"opencode", "tool"},
	} {
		t.Run(tc.engine+"/"+tc.activity, func(t *testing.T) {
			f := newControllerFixture(t)
			root, work := os.Getenv("CXRUN_STATE"), t.TempDir()
			t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
			policy := t.TempDir()
			t.Setenv("CX_POLICY_DIR", policy)
			snapWriteTest(t, filepath.Join(policy, "preamble.md"), "")
			t.Setenv("CX_SNAPSHOT_STORE", filepath.Join(f.home, "snapshots"))
			t.Setenv("FIXMODE", "first-failure")
			t.Setenv("FIXTURE_FIRST_TURN_WORK", tc.activity)
			prompt := filepath.Join(f.home, "prompt")
			snapWriteTest(t, prompt, "task")
			cliOutput(t, 0, nil, "git", "-C", work, "init", "-q")
			snapWriteTest(t, filepath.Join(work, "input.txt"), "input")
			snapWriteTest(t, filepath.Join(work, ".gitignore"), "ignored\n")
			installFirstFailureEngine(t, f, tc.engine)

			const addr = "local:p/first-failure"
			args := []string{"run", "local", work, "first-failure", prompt, "--engine", tc.engine, "--no-tools", "--context", "none"}
			if tc.engine != "codex" {
				args = append(args, "--inplace")
			}
			if tc.engine == "opencode" {
				args = append(args, "--model", "fixture/model")
			}
			cliOutput(t, 0, nil, f.cx, args...)
			t.Cleanup(func() { cliOutput(t, 0, nil, f.cx, "close", addr) })
			cliOutput(t, 1, nil, f.cx, "wait", addr, "--timeout", "15s")
			retryable := tc.activity == "none"
			raw := cliOutput(t, 0, nil, f.cx, "status", addr, "--json")
			var s status
			if err := json.Unmarshal(raw, &s); err != nil || s.CompletedStatus != "failed" || s.Finished != 1 ||
				s.CompletedRetryable != retryable || strings.Contains(string(raw), `"last_completed_retryable"`) != retryable {
				t.Fatalf("status = %s (%v)", raw, err)
			}
			if tc.activity == "edit" {
				// The engine reported no diff, so only the sealed patch can count this file.
				if strings.Contains(string(raw), `"changed_files":0`) {
					t.Fatalf("status hides the edited file: %s", raw)
				}
				cliOutput(t, 0, nil, f.cx, "patch", addr)
				raw = cliOutput(t, 0, nil, f.cx, "status", addr, "--json")
				if !strings.Contains(string(raw), `"changed_files":1,"changed_files_source":"sealed_patch"`) {
					t.Fatalf("status after sealing = %s", raw)
				}
			}
			raw = cliOutput(t, 0, nil, f.cx, "show", addr, "--full")
			var shown struct{ Report string }
			if err := json.Unmarshal(raw, &shown); err != nil {
				t.Fatalf("show = %s (%v)", raw, err)
			}
			report := shown.Report
			if !strings.Contains(report, failedReportHeading) || !strings.Contains(report, fmt.Sprintf("retry=%t\n", retryable)) ||
				strings.Contains(report, "Safe to retry") != retryable {
				t.Fatalf("failure report = %s", report)
			}
			if retryable && !strings.Contains(report, "cx run 'local' ORIGINAL_DIR NEW_TAG ORIGINAL_PROMPT_FILE --engine "+tc.engine) {
				t.Fatalf("retry command missing from %s", report)
			}
			if tc.engine == "codex" && retryable {
				ctx, cancel := fixtureContext(t)
				defer cancel()
				dir := filepath.Join(root, "p", "first-failure")
				if _, err := awaitFixtureStatus(ctx, dir, func(s status) bool { return s.final }); err != nil {
					t.Fatal(err)
				}
				cliOutput(t, 0, nil, f.cx, "resume", addr)
				resumed, err := awaitFixtureStatus(ctx, dir, func(resumed status) bool {
					return resumed.Restarts > s.Restarts && resumed.State == "waiting"
				})
				if err != nil || resumed.Finished != 1 || resumed.LastCompleted != s.LastCompleted || !resumed.CompletedRetryable {
					t.Fatalf("resume = %+v (%v)", resumed, err)
				}
			}
		})
	}
}

func installFirstFailureEngine(t *testing.T, f controllerFixture, engine string) {
	t.Helper()
	path := filepath.Join(f.home, engine)
	switch engine {
	case "codex":
		if err := os.Symlink(f.cx, path); err != nil {
			t.Fatal(err)
		}
	case "claude":
		writeCredentialFixture(t, path, `#!/bin/sh
case "$1" in
  --version) echo fixture; exit 0 ;;
  auth) echo '{"loggedIn":true}'; exit 0 ;;
esac
if [ "$FIXTURE_FIRST_TURN_WORK" = tool ]; then
  echo '{"type":"assistant","message":{"content":[{"type":"tool_use","name":"Bash"}]}}'
fi
echo '{"type":"result","is_error":true,"result":"fixture provider unavailable"}'
`, 0700)
	case "opencode":
		writeCredentialFixture(t, path, `#!/bin/sh
case "$1" in
  --version) echo fixture; exit 0 ;;
  auth) echo '{"connections":[{"id":"fixture"}]}'; exit 0 ;;
esac
if [ "$FIXTURE_FIRST_TURN_WORK" = tool ]; then
  echo '{"type":"tool_use","part":{"type":"tool","tool":"shell"}}'
fi
echo '{"type":"error","error":{"type":"provider-unavailable","message":"fixture provider unavailable"}}'
`, 0700)
	}
}
