package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestControllerResumeModel(t *testing.T) {
	for _, engine := range engineNames() {
		t.Run(engine, func(t *testing.T) {
			f := newControllerFixture(t)
			t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
			t.Setenv("CX_POLICY_DIR", t.TempDir())
			t.Setenv("CXRUN_PREAMBLE_FILE", "")
			t.Setenv("CX_SNAPSHOT_STORE", filepath.Join(f.home, "snapshots"))
			root := os.Getenv("CXRUN_STATE")
			record, work := t.TempDir(), t.TempDir()
			t.Setenv("FIXTURE_RECORD", record)
			prompt := filepath.Join(f.home, "prompt")
			writeCredentialFixture(t, prompt, "task", 0600)

			old, next := "old-model", "new-model"
			follow, thread := "follow", "fixture-session"
			var startFlags []string
			switch engine {
			case "codex":
				t.Setenv("FIXTURE_MODEL_RECORD", record)
				t.Setenv("FIXMODE", "resume-model")
				if err := os.Symlink(f.cx, filepath.Join(f.home, "codex")); err != nil {
					t.Fatal(err)
				}
				follow, thread = "second round", "thread"
				// Use a snapshot-backed job to catch accidental workspace reclamation.
				cliOutput(t, 0, nil, "git", "-C", work, "init", "-q")
				snapWriteTest(t, filepath.Join(work, "initial.txt"), "initial")
			case "claude":
				writeCredentialFixture(t, filepath.Join(f.home, "claude"), claudeConversationFixture, 0700)
				snapWriteTest(t, filepath.Join(work, "release-first"), "")
				startFlags = append(startFlags, "--inplace")
			case "agy":
				writeCredentialFixture(t, filepath.Join(f.home, "agy"), agyConversationFixture, 0700)
				snapWriteTest(t, filepath.Join(work, "release-first"), "")
				startFlags = append(startFlags, "--inplace")
			case "opencode":
				writeCredentialFixture(t, filepath.Join(f.home, "opencode"), opencodeFixture, 0700)
				old, next, thread = "anthropic/old-model", "another-provider/new-model", "ses_main"
				startFlags = append(startFlags, "--inplace")
			}
			const id, addr = "p/resume-model", "local:p/resume-model"
			dir := filepath.Join(root, filepath.FromSlash(id))
			ctx, cancel := fixtureContext(t)
			defer cancel()
			h := &testRuns{t: t, ctx: ctx, root: root}
			defer func() {
				if _, err := os.Stat(dir); err == nil {
					cliOutput(t, 0, nil, f.cx, "close", addr)
				}
			}()
			args := []string{"run", "local", work, "resume-model", prompt,
				"--engine", engine, "--model", old, "--effort", "low", "--no-tools"}
			cliOutput(t, 0, nil, f.cx, append(args, startFlags...)...)
			initial := h.await(id, func(s status) bool { return s.State == "waiting" && s.Finished == 1 })
			if engine == "codex" && !initial.CompletedRateLimited {
				t.Fatalf("expected the initial turn to hit a rate limit: %+v", initial)
			}
			var saved config
			if err := readJobConfig(dir, &saved); err != nil {
				t.Fatal(err)
			}
			keptFile := filepath.Join(saved.Dir, "kept-by-resume")
			snapWriteTest(t, keptFile, "keep")

			want := modelOptions{Model: next, Effort: "medium"}
			resumeArgs := []string{"resume", addr, "--model", want.Model}
			if engine == "opencode" {
				want.Effort = "low"
				for _, invalid := range []struct {
					message string
					code    int
					flags   []string
				}{
					{"PROVIDER/MODEL", 2, []string{"--model", "unqualified"}},
					{"--effort requires a non-empty value", 2, []string{"--effort="}},
					{"mutually exclusive", 2, []string{"--effort", "medium", "--hard"}},
				} {
					_, diag := cliStreams(t, invalid.code, nil, f.cx, append([]string{"resume", addr}, invalid.flags...)...)
					if !strings.Contains(diag, invalid.message) {
						t.Fatalf("resume %v: %s", invalid.flags, diag)
					}
				}
				assertResumeModelStatus(t, f, addr, modelOptions{Model: old, Effort: "low"})
				var s status
				if err := loadJobStatusInto(dir, &s); err != nil || s.PID != initial.PID || s.Restarts != initial.Restarts {
					t.Fatalf("invalid resume changed runner: %+v (%v)", s, err)
				}
			} else {
				resumeArgs = append(resumeArgs, "--effort", want.Effort)
			}
			hs, err := loadEndpoints()
			if err != nil {
				t.Fatal(err)
			}
			seedModelCatalogue(t, hs, "local", "", "global", engine, []modelInfo{{ID: old}}, observationTime(ctx))
			_, diag := cliStreams(t, 0, nil, f.cx, resumeArgs...)
			if !strings.Contains(diag, want.Model+`" is not in the cached model list`) {
				t.Fatalf("expected model notice for %s, got %s", want.Model, diag)
			}
			h.await(id, func(s status) bool { return s.State == "waiting" && s.Restarts == initial.Restarts+1 })
			tail, err := inboxTail(dir, stateCursor{})
			if err != nil {
				t.Fatal(err)
			}
			defer closeBestEffort(tail)
			records, err := tail.Next()
			if err != nil {
				t.Fatal(err)
			}
			var source *closeSource
			for _, record := range records {
				if record.Kind == "close" {
					var marker controlMarker
					if err = json.Unmarshal(record.Value, &marker); err != nil {
						t.Fatal(err)
					}
					source = marker.Source
				}
			}
			if source == nil || source.Command != "cx resume" || source.Session != "fixture" || source.Reason == "" {
				t.Fatalf("model restart close source: %+v", source)
			}
			assertResumeModelStatus(t, f, addr, want)
			cliOutput(t, 0, nil, f.cx, "say", addr, follow)
			final := h.await(id, func(s status) bool { return s.State == "waiting" && s.Finished == 2 })
			if final.Thread != thread || final.Thread != initial.Thread || final.RunID != initial.RunID || final.CompletedStatus != "completed" {
				t.Fatalf("resume changed session or failed: %+v", final)
			}
			if data, err := os.ReadFile(keptFile); err != nil || string(data) != "keep" {
				t.Fatalf("resume lost workspace file: %q (%v)", data, err)
			}
			assertResumeEngineModel(t, record, engine, thread, want)

			if engine == "opencode" {
				cliOutput(t, 0, nil, f.cx, "resume", addr, "--hard")
				h.await(id, func(s status) bool { return s.State == "waiting" && s.Restarts == final.Restarts+1 })
				want.Effort = "high"
				assertResumeModelStatus(t, f, addr, want)
				cliOutput(t, 0, nil, f.cx, "close", addr)
				cliOutput(t, 0, nil, f.cx, "resume", addr)
				h.await(id, func(s status) bool { return s.State == "waiting" && s.Restarts == final.Restarts+2 })
				assertResumeModelStatus(t, f, addr, want)
				cliOutput(t, 0, nil, f.cx, "say", addr, follow)
				h.await(id, func(s status) bool { return s.State == "waiting" && s.Finished == 3 })
				assertResumeEngineModel(t, record, engine, thread, want)
			}
		})
	}
}

func assertResumeModelStatus(t *testing.T, f controllerFixture, addr string, want modelOptions) {
	t.Helper()
	out := cliOutput(t, 0, nil, f.cx, "status", addr)
	var got modelOptions
	if err := json.Unmarshal(out, &got); err != nil || got != want {
		t.Fatalf("status: wanted %+v, got %s (%v)", want, out, err)
	}
	out = cliOutput(t, 0, nil, f.cx, "ls", "--json")
	got = modelOptions{}
	if err := json.Unmarshal(out, &got); err != nil || got != want {
		t.Fatalf("ls: wanted %+v, got %s (%v)", want, out, err)
	}
}

func assertResumeEngineModel(t *testing.T, record, engine, thread string, want modelOptions) {
	t.Helper()
	read := func(name string) []byte {
		t.Helper()
		data, err := os.ReadFile(filepath.Join(record, name))
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	if engine == "codex" {
		for _, name := range []string{"thread-resume", "turn-start"} {
			data := read(name)
			var params struct {
				modelOptions
				Thread string `json:"threadId"`
				Config struct {
					Effort string `json:"model_reasoning_effort"`
				}
			}
			err := json.Unmarshal(data, &params)
			if name == "thread-resume" {
				params.Effort = params.Config.Effort
			}
			if err != nil || params.Thread != thread || params.modelOptions != want {
				t.Fatalf("%s received %s (%v)", name, data, err)
			}
		}
		return
	}
	calls := strings.Split(strings.TrimSpace(string(read("args"))), "\n")
	args := strings.Fields(calls[len(calls)-1])
	switch engine {
	case "claude":
		if flagValue(args, "--resume") != thread || flagValue(args, "--model") != want.Model || flagValue(args, "--effort") != want.Effort {
			t.Fatalf("Claude argv %v", args)
		}
	case "agy":
		if flagValue(args, "--conversation") != thread || flagValue(args, "--model") != want.Model || flagValue(args, "--effort") != want.Effort {
			t.Fatalf("Antigravity argv %v", args)
		}
	case "opencode":
		if flagValue(args, "--session") != thread || flagValue(args, "--model") != want.Model+"#"+want.Effort {
			t.Fatalf("OpenCode argv %v", args)
		}
	}
}
