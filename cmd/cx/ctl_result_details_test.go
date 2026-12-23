package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCommandResultDetails(t *testing.T) {
	f := newControllerFixture(t)
	payload := bytes.Repeat([]byte("first\r\n\x00\xfflast"), 900)
	work := filepath.Join(f.home, "work")
	if err := os.MkdirAll(filepath.Join(work, "artifacts"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(work, "artifacts", "payload.bin"), payload, 0600); err != nil {
		t.Fatal(err)
	}
	const job = "p/binary"
	cliOutput(t, 37, nil, f.cx, "exec", "local", "--tag", "binary", "--cwd", work, "--wait", "--",
		"sh", "-c", "cat artifacts/payload.bin; exit 37")

	if stdout := cliOutput(t, 0, nil, f.cx, "result", job, "--log", "--max-bytes", "1"); !bytes.Equal(stdout, payload) {
		t.Fatalf("result log changed: got %d bytes, want %d", len(stdout), len(payload))
	}
	var result resultOutput
	data := cliOutput(t, 0, nil, f.cx, "result", job, "--json", "--max-bytes", "1")
	if err := json.Unmarshal(data, &result); err != nil {
		t.Fatal(err, string(data))
	}
	if result.Job != job || result.Engine != "cmd" || result.Status == nil || *result.Status != "failed" ||
		result.ExitCode == nil || *result.ExitCode != 37 || result.Turn != 1 || result.LogPath == nil ||
		filepath.Base(*result.LogPath) != "output.log" || filepath.Base(result.ReportPath) != "last.md" ||
		filepath.Base(result.PatchManifest) != "result.json" || len(result.Artifacts) != 1 {
		t.Fatalf("unexpected result metadata: %s", data)
	}
	for _, path := range []string{*result.LogPath, result.Artifacts[0].Path} {
		if actual, err := os.ReadFile(path); err != nil || !bytes.Equal(actual, payload) {
			t.Fatalf("%s: %d bytes, %v", path, len(actual), err)
		}
	}
	cliOutput(t, 2, nil, f.cx, "result", job, "--json", "--log")
	cliOutput(t, 2, nil, f.cx, "result", job, "--full", "--log")
}

func TestCommandResultSummary(t *testing.T) {
	f := newControllerFixture(t)
	// A caller running under a repository subdirectory must see all paths.
	caller := t.TempDir()
	cliOutput(t, 0, nil, "git", "init", "--quiet", caller)
	subdir := filepath.Join(caller, "subdir")
	if err := os.Mkdir(subdir, 0700); err != nil {
		t.Fatal(err)
	}
	t.Chdir(subdir)
	// An explicit submission host wins over the project default on later reads.
	t.Setenv("CX_DEFAULT_HOST", "linux")
	const job = "p/summary"
	src := filepath.Join(f.home, "input")
	snapWriteTest(t, filepath.Join(src, "original"), "base\n")
	cliOutput(t, 0, nil, f.cx, "run", "local", src, "summary", "--project", "p", "--cmd", "--", "sh", "-c",
		`echo changed > original && mkdir artifacts && echo asset > artifacts/test &&
		dd if=/dev/zero of=large.pyd bs=1024 count=128 2>/dev/null && echo report; exit 7`)
	out := cliOutput(t, 0, nil, f.cx, "result", job, "--summary", "--wait", "--timeout", "2m")
	var summary commandSummary
	if err := json.Unmarshal(out, &summary); err != nil {
		t.Fatal(err)
	}
	if summary.Job != job || summary.Engine != "cmd" || summary.Number != 1 || summary.RunID == "" ||
		summary.ExitCode == nil || *summary.ExitCode != 7 || summary.Status == nil || *summary.Status != "failed" ||
		!strings.Contains(summary.Report, "report") || !strings.Contains(summary.Diffstat, "original") ||
		!strings.Contains(summary.Diffstat, "large.pyd") || len(out) > 4096 {
		t.Fatalf("unexpected command summary: %.4096s", out)
	}
	dir := filepath.Join(os.Getenv("CXRUN_STATE"), filepath.FromSlash(job))
	var s status
	if err := loadJobStatusInto(dir, &s); err != nil {
		t.Fatal(err)
	}
	work, err := workDir(dir, s)
	if err != nil {
		t.Fatal(err)
	}
	dest, err := resultDest("local", job, s.RunID, "1")
	if err != nil {
		t.Fatal(err)
	}
	for _, details := range []bool{false, true} {
		archive := resultVariant(filepath.Join(work, "result", "turn-1"), details) + ".tar.gz"
		for _, path := range []string{archive, resultVariant(dest, details)} {
			if _, statErr := os.Stat(path); !os.IsNotExist(statErr) {
				t.Fatalf("summary should leave %s absent, got %v", path, statErr)
			}
		}
	}
	cliOutput(t, 2, nil, f.cx, "result", job, "--summary", "--log")
	got := cliOutput(t, 0, nil, f.cx, "result", job, "--turn", "1", "--run-id", s.RunID, "--full")
	if !bytes.Contains(got, []byte("artifacts/test (6 bytes)")) {
		t.Fatalf("missing artifact: %s", got)
	}
	if patch := cliOutput(t, 0, nil, f.cx, "patch", job, "--repo", "input", "--full"); !bytes.Contains(patch, []byte("+changed\n")) {
		t.Fatal("missing patch after command summary")
	}
	if again := cliOutput(t, 7, nil, f.cx, "result", job, "--summary", "--turn", "1", "--run-id", s.RunID, "--exit-code"); !bytes.Equal(again, out) {
		t.Fatal("summary changed after full collection")
	}
}

func TestResultPropagatesCommandExitAfterOutput(t *testing.T) {
	f := newControllerFixture(t)
	const addr, line = "local:p/exit-result", "command output\n"
	cliOutput(t, 7, nil, f.cx, "exec", "local", "--tag", "exit-result", "--cwd", t.TempDir(), "--wait", "--",
		"sh", "-c", `printf 'command output\n'; exit 7`)
	if help := cliOutput(t, 0, nil, f.cx, "result", "--help"); !bytes.Contains(help, []byte("--exit-code")) {
		t.Fatalf("result help lacks exit-code: %s", help)
	}
	if out := cliOutput(t, 0, nil, f.cx, "result", addr, "--wait", "--log"); string(out) != line {
		t.Fatalf("ordinary log: %q", out)
	}
	if out, diagnostic := cliStreams(t, 7, nil, f.cx, "result", addr, "--wait", "--log", "--exit-code"); string(out) != line || !strings.Contains(diagnostic, "command exit code 7") {
		t.Fatalf("log and propagated exit: %q, %s", out, diagnostic)
	}
	out := cliOutput(t, 7, nil, f.cx, "result", addr, "--wait", "--json", "--exit-code")
	var result resultOutput
	if err := json.Unmarshal(out, &result); err != nil || result.ExitCode == nil || *result.ExitCode != 7 || result.LogPath == nil {
		t.Fatalf("JSON and propagated exit: %s (%v)", out, err)
	}
	brokeWriter := errors.New("fixture could not write result")
	for _, logOnly := range []bool{true, false} {
		writer := waitWriterFunc(func([]byte) (int, error) { return 0, brokeWriter })
		if err := displayResultDetails(writer, filepath.Dir(result.PatchManifest), addr, logOnly, true, nil, ""); !errors.Is(err, brokeWriter) {
			t.Fatalf("output error lost (log only %t): %v", logOnly, err)
		}
	}
	if err := os.Remove(*result.LogPath); err != nil {
		t.Fatal(err)
	}
	if out, diagnostic := cliStreams(t, 2, nil, f.cx, "result", addr, "--turn", "1", "--log", "--exit-code"); len(out) != 0 || !strings.Contains(diagnostic, "read result log") || strings.Contains(diagnostic, "command exit code 7") {
		t.Fatalf("missing cached log: %q, %s", out, diagnostic)
	}
	if out, diagnostic := cliStreams(t, 44, nil, f.cx, "result", addr, "--turn", "2", "--log", "--exit-code"); len(out) != 0 || !strings.Contains(diagnostic, "turn 2 not sealed") {
		t.Fatalf("unavailable result: %q, %s", out, diagnostic)
	}
	cliOutput(t, 2, nil, f.cx, "result", addr, "--exit-code")
}

func TestResultExitCodeUnavailableAndPortableRange(t *testing.T) {
	const windowsExit = int64(0xC0000005)
	for _, tc := range []struct {
		name, engine, diagnostic string
		code                     int
		commandCode              *int64
	}{
		{"unknown", "cmd", "command exit code unavailable", 44, nil},
		{"agent", "codex", "--exit-code requires a command job", 2, nil},
		{"windows", "cmd", "command exit code 3221225477", 125, new(windowsExit)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newControllerFixture(t)
			root := os.Getenv("CXRUN_STATE")
			s := status{Project: "p", Job: tc.name, RunID: "fixture", Engine: tc.engine, State: "done",
				Finished: 1, Turn: "1", LastCompleted: "1", CompletedStatus: "completed", ExitCode: tc.commandCode}
			dir := filepath.Join(root, "p", tc.name)
			if err := writeFixtureStatus(dir, s, "result body"); err != nil {
				t.Fatal(err)
			}
			out, diagnostic := cliStreams(t, tc.code, nil, f.cx, "result", "local:p/"+tc.name, "--json", "--exit-code")
			var result resultOutput
			if err := json.Unmarshal(out, &result); err != nil || result.LogPath != nil || result.Turn != 1 || !strings.Contains(diagnostic, tc.diagnostic) {
				t.Fatalf("exit code and diagnostic: %s, %s", out, diagnostic)
			}
		})
	}
}

func TestCodexResultDetailsFromSealedTurn(t *testing.T) {
	f := newControllerFixture(t)
	const job = "p/codex-log"
	dir := filepath.Join(os.Getenv("CXRUN_STATE"), filepath.FromSlash(job))
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	s := status{
		Job: "codex-log", Project: "p", State: "done", RunID: "fixture", Engine: "codex",
		Turn: "second", LastCompleted: "second", CompletedStatus: "completed", Finished: 2,
	}
	if err := writeFixtureStatus(dir, s, "second report\n"); err != nil {
		t.Fatal(err)
	}
	cliOutput(t, 2, nil, f.cx, "result", job, "--summary")
	cliOutput(t, 0, nil, f.cx, "result", job, "--wait")
	first := "1\ttime\tturn/started\tfirst\n2\ttime\tturn/completed\tfirst completed\n"
	second := "3\ttime\tturn/start\treply → second\r\n4\ttime\tturn/completed\tsecond completed\r\n"
	trailing := "5\ttime\tdone\tagent exited\n"
	if err := os.WriteFile(filepath.Join(dir, "progress.log"), []byte(first+second+trailing), 0600); err != nil {
		t.Fatal(err)
	}
	if data := cliOutput(t, 0, nil, f.cx, "result", job, "--log", "--wait"); string(data) != second {
		t.Fatalf("wrong turn bytes: %q", data)
	}
	data := cliOutput(t, 0, nil, f.cx, "result", job, "--json")
	var result resultOutput
	if err := json.Unmarshal(data, &result); err != nil || result.Engine != "codex" || result.Status == nil ||
		*result.Status != "done" || result.Turn != 2 || result.ExitCode != nil || result.LogPath == nil ||
		filepath.Base(*result.LogPath) != "progress.log" || result.Artifacts == nil {
		t.Fatalf("unexpected result metadata: %s (%v)", data, err)
	}
}

func TestResultDetailsKeepsCompletedLogWhenJobAdvances(t *testing.T) {
	s := status{Job: "log", State: "waiting", RunID: "run", Engine: "codex",
		Turn: "first", LastCompleted: "first", Finished: 1, TurnStatus: "completed", CompletedStatus: "completed"}
	r := waitFixture(t, t.TempDir(), "log", s)
	if err := r.publishTurnReport("first", []byte("first report")); err != nil {
		t.Fatal(err)
	}
	folder, err := sealTurn(t.Context(), r.dir, s, 1)
	if err != nil {
		t.Fatal(err)
	}
	first := "1\ttime\tturn/started\tfirst\n2\ttime\tturn/completed\tfirst completed\n"
	log := first + "3\ttime\tturn/started\tsecond\n"
	if err = os.WriteFile(filepath.Join(r.dir, "progress.log"), []byte(log), 0600); err != nil {
		t.Fatal(err)
	}
	stage := t.TempDir()
	progress := waitWriterFunc(func(p []byte) (int, error) {
		if r.s.Turn != "second" {
			r.s.State, r.s.Turn, r.s.TurnStatus = "running", "second", "inProgress"
			return len(p), r.save()
		}
		return len(p), nil
	})
	if err = stageResultDetails(t.Context(), r.dir, folder, stage, s, progress); err != nil {
		t.Fatal(err)
	}
	var m turnResult
	if err = readJSON(filepath.Join(stage, "result.json"), &m); err != nil || m.ResultDetails == nil || m.Status == nil || *m.Status != s.State || m.Log != "progress.log" {
		t.Fatalf("result details: %+v, %v", m.ResultDetails, err)
	}
	if b, err := os.ReadFile(filepath.Join(stage, m.Log)); err != nil || string(b) != first {
		t.Fatalf("archived log: %q, %v", b, err)
	}
}

func TestResultJSONLegacyArchiveKeepsSelectedTurnEvidence(t *testing.T) {
	f := newControllerFixture(t)
	const id, addr = "p/old-result", "local:p/old-result"
	const report = "old intermediate report"
	s := status{Project: "p", Job: "old-result", Engine: "codex", RunID: "old-result", State: "waiting",
		Finished: 1, Turn: "first", LastCompleted: "first", TurnStatus: "interrupted", CompletedStatus: "interrupted"}
	r := waitFixture(t, os.Getenv("CXRUN_STATE"), id, s)
	if err := r.publishTurnReport(s.Turn, []byte(report)); err != nil {
		t.Fatal(err)
	}
	folder, err := sealTurn(t.Context(), r.dir, s, 1)
	if err != nil {
		t.Fatal(err)
	}
	r.s.Finished, r.s.Turn, r.s.LastCompleted = 2, "second", "second"
	r.s.TurnStatus, r.s.CompletedStatus = "completed", "completed"
	if err = r.save(); err != nil {
		t.Fatal(err)
	}
	progress := "1\ttime\tturn/started\tfirst\n2\ttime\tfailed\tturn first exceeded 6m0s\n3\ttime\tturn/completed\tfirst interrupted\n"
	progress += "4\ttime\tturn/started\tsecond\n5\ttime\tfailed\tturn second exceeded 20m0s\n6\ttime\tturn/completed\tsecond completed\n"
	if err = os.WriteFile(filepath.Join(r.dir, "progress.log"), []byte(progress), 0600); err != nil {
		t.Fatal(err)
	}
	query := func(kind string, flags ...string) resultOutput {
		t.Helper()
		data := cliOutput(t, 0, nil, f.cx, append([]string{"result", addr, "--turn", "1", "--json"}, flags...)...)
		var got resultOutput
		if decodeErr := json.Unmarshal(data, &got); decodeErr != nil || got.Turn != 1 || got.Outcome == nil || *got.Outcome != "interrupted" ||
			got.EndReason == nil || *got.EndReason != (turnEndReason{Kind: "turn_timeout", Limit: "6m0s"}) ||
			got.ReportKind != kind || got.ExitCode != nil {
			t.Fatalf("old result: %s (%v)", data, decodeErr)
		}
		return got
	}
	old := query("unknown", "--refresh")
	archivePath := resultVariant(folder, true) + ".tar.gz"
	beforeArchive, err := os.ReadFile(archivePath)
	if err != nil {
		t.Fatal(err)
	}
	beforeManifest, err := os.ReadFile(old.PatchManifest)
	if err != nil {
		t.Fatal(err)
	}
	events := filepath.Join(r.dir, "events.jsonl")
	// The later turn deliberately uses the same text. Its final phase is unrelated.
	records := `{"method":"item/completed","params":{"turnId":"first","item":{"type":"agentMessage","phase":"commentary","text":"old intermediate report"}}}` + "\n"
	records += `{"method":"item/completed","params":{"turnId":"second","item":{"type":"agentMessage","phase":"final_answer","text":"old intermediate report"}}}` + "\n"
	if err := os.WriteFile(events, []byte(records), 0600); err != nil {
		t.Fatal(err)
	}
	current := query("progress", "--refresh")
	if got, err := os.ReadFile(archivePath); err != nil || !bytes.Equal(got, beforeArchive) {
		t.Fatalf("legacy detailed archive changed (%v)", err)
	}
	if got, err := os.ReadFile(current.PatchManifest); err != nil || !bytes.Equal(got, beforeManifest) {
		t.Fatalf("cached sealed manifest changed (%v)", err)
	}
	if err := os.Remove(events); err != nil {
		t.Fatal(err)
	}
	query("progress")
}

func TestResultOutputClarity(t *testing.T) {
	f := newControllerFixture(t)
	t.Setenv("CLAUDE_CODE_HOST_SESSION_ID", "local_x")
	const job = "p/report"
	dir := filepath.Join(os.Getenv("CXRUN_STATE"), filepath.FromSlash(job))
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	state := status{Job: "report", Project: "p", RunID: "fixture", State: "done",
		Turn: "turn-id", LastCompleted: "turn-id", Finished: 1, CompletedStatus: "completed"}
	const report = "STATUS: DONE\nSummary.\n\n## Details\nExpanded report.\n"
	if err := writeFixtureStatus(dir, state, report); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "progress.log"), nil, 0600); err != nil {
		t.Fatal(err)
	}

	dest, err := resultDest("local", job, state.RunID, "1")
	if err != nil {
		t.Fatal(err)
	}
	reportPath := filepath.Join(dest, "last.md")
	out, diag := cliStreams(t, 0, nil, f.cx, "result", job, "--path")
	if string(out) != reportPath+"\n" || diag != "" {
		t.Fatalf("uncached report path: stdout=%q stderr=%q", out, diag)
	}
	out, diag = cliStreams(t, 0, nil, f.cx, "result", job, "--timeout", "1m")
	if string(out) != reportPath+"\nSTATUS: DONE\nSummary.\n" ||
		diag != "cx: summary shown; full report: "+reportPath+" (use --full)\n" {
		t.Fatalf("summary: stdout=%q stderr=%q", out, diag)
	}
	out, diag = cliStreams(t, 0, nil, f.cx, "result", job, "--full")
	if !bytes.Contains(out, []byte(report)) || strings.Contains(diag, "summary shown") {
		t.Fatalf("full report: stdout=%q stderr=%q", out, diag)
	}
	out, diag = cliStreams(t, 0, nil, f.cx, "result", job, "--turn", "1", "--path")
	if _, err := os.Stat(resultVariant(dest, true)); !os.IsNotExist(err) {
		t.Fatalf("--path created a detailed cache: %v", err)
	}
	var result resultOutput
	data := cliOutput(t, 0, nil, f.cx, "result", job, "--json")
	if err := json.Unmarshal(data, &result); err != nil {
		t.Fatal(err, string(data))
	}
	if string(out) != reportPath+"\n" || !filepath.IsAbs(result.ReportPath) || diag != "" {
		t.Fatalf("report path: stdout=%q stderr=%q JSON=%s", out, diag, data)
	}
	if b, err := os.ReadFile(result.ReportPath); err != nil || string(b) != report {
		t.Fatalf("report at %s: %q, %v", result.ReportPath, b, err)
	}
	if err := os.Rename(dest, dest+".saved"); err != nil {
		t.Fatal(err)
	}
	out, diag = cliStreams(t, 0, nil, f.cx, "result", job, "--path")
	if string(out) != result.ReportPath+"\n" || diag != "" {
		t.Fatalf("cached detailed report path: stdout=%q stderr=%q", out, diag)
	}
	for _, flag := range []string{"--full", "--json", "--log"} {
		cliOutput(t, 2, nil, f.cx, "result", job, "--path", flag)
	}
}

func TestCommandResultFailureContext(t *testing.T) {
	f := newControllerFixture(t)
	const addr = "local:p/context"
	cliOutput(t, 37, nil, f.cx, "exec", "local", "--tag", "context", "--wait", "--", "sh", "-c", `
printf 'early error\nold exit status 2\nsurrounding output\nbuild exited with retry\nexit_code=37\nfollowing output\n'
i=0
while [ "$i" -lt 1600 ]; do
	printf 'later output intentionally pushes diagnostics out of the report tail\n'
	i=$((i + 1))
done
exit 37`)
	for _, args := range [][]string{{"result", addr}, {"result", addr, "--json"}} {
		out := cliOutput(t, 0, nil, f.cx, args...)
		var excerpt string
		if len(args) == 2 {
			if !bytes.Contains(out, []byte("Command exit code: 37")) {
				t.Fatalf("text result lacks exit code: %s", out)
			}
			excerpt = string(out)
		} else {
			var result resultOutput
			if err := json.Unmarshal(out, &result); err != nil || result.ExitCode == nil || *result.ExitCode != 37 {
				t.Fatalf("invalid JSON result: %s (%v)", out, err)
			}
			excerpt = result.FailureContext
		}
		if !strings.Contains(excerpt, "surrounding output\nbuild exited with retry\nexit_code=37\nfollowing output") || strings.Contains(excerpt, "old exit status") {
			t.Fatalf("unexpected failure context: %q", excerpt)
		}
	}
}

func TestCommandResultFirstErrorContext(t *testing.T) {
	f := newControllerFixture(t)
	const addr = "local:p/first-error"
	cliOutput(t, 1, nil, f.cx, "exec", "local", "--tag", "first-error", "--wait", "--", "sh", "-c",
		"set -e; printf 'before\nerror: first failure\nafter\nerror: secondary failure\n'; false")
	var state status
	out := cliOutput(t, 0, nil, f.cx, "status", addr)
	if err := json.Unmarshal(out, &state); err != nil || state.FailedCommand == nil ||
		state.FailedCommand.ExitCode != 1 || !strings.HasPrefix(state.FailedCommand.Command, "sh -c ") {
		t.Fatalf("unexpected failed command: %s (%v)", out, err)
	}
	var result resultOutput
	out = cliOutput(t, 0, nil, f.cx, "result", addr, "--json")
	if err := json.Unmarshal(out, &result); err != nil || !strings.HasPrefix(result.FailureContext, "before\nerror: first failure\nafter") {
		t.Fatalf("missing first error context: %s (%v)", out, err)
	}
}
