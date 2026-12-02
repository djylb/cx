package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type refreshTurnCapture struct{ input []fields }

func (c *refreshTurnCapture) start(r *runner, input any, id string) error {
	c.input = input.([]fields)
	return r.begin(id)
}
func (*refreshTurnCapture) interrupt(*runner) {}

func TestRefreshQueuesAndRebasesCheckout(t *testing.T) {
	f := newControllerFixture(t)
	ctx := snapTestCtx(t)
	source := filepath.Join(t.TempDir(), "source")
	snapWriteTest(t, filepath.Join(source, "upstream"), "old\n")
	snapWriteTest(t, filepath.Join(source, "conflict"), "old\n")
	git := func(args ...string) {
		t.Helper()
		cliOutput(t, 0, nil, "git", append([]string{"-C", source}, args...)...)
	}
	git("init", "-q")
	git("add", "--all")
	git("-c", "user.name=fixture", "-c", "user.email=fixture@example.invalid", "commit", "-qm", "baseline")

	initial, manifest, err := Freeze(ctx, source, FreezeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	const id = "p/refresh"
	s := status{Job: "refresh", Project: "p", RunID: "fixture", Engine: "codex", State: "running",
		Turn: "first", TurnStatus: "inProgress"}
	r := waitFixture(t, os.Getenv("CXRUN_STATE"), id, s)
	r.log, err = os.Create(filepath.Join(r.dir, "progress.log"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeBestEffort(r.log) })
	work := filepath.Join(os.Getenv("CXRUN_STATE"), ".work", id)
	prep, err := Materialize(ctx, work, manifest, "")
	if err != nil {
		t.Fatal(err)
	}
	r.c.Dir = prep.Source
	if err = writeJSON(filepath.Join(work, "request.json"), jobSubmission{Snapshot: initial}); err != nil {
		t.Fatal(err)
	}
	origin, err := originFile("local", id, s.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if err = writeJSON(origin, submissionOrigin{Snapshot: initial, Source: source}); err != nil {
		t.Fatal(err)
	}
	snapWriteTest(t, filepath.Join(prep.Source, "job"), "job change\n")
	checkFileCount := func(command string, want int, source string) {
		t.Helper()
		var view struct {
			Files  int    `json:"changed_files"`
			Source string `json:"changed_files_source"`
		}
		out := cliOutput(t, 0, nil, f.cx, command, "local:"+id)
		if decodeErr := json.Unmarshal(out, &view); decodeErr != nil || view.Files != want || view.Source != source {
			t.Fatalf("%s after an unreported worktree edit: %s (%v)", command, out, decodeErr)
		}
	}
	checkFileCount("status", 0, "engine_events")
	checkFileCount("show", 0, "engine_events")
	snapWriteTest(t, filepath.Join(source, "upstream"), "new baseline\n")
	cliOutput(t, 0, nil, f.cx, "refresh", "local:"+id)
	if base, readErr := readJobBaseline(work); readErr != nil || base.Snapshot != "" {
		t.Fatalf("baseline changed during active turn: %+v, %v", base, readErr)
	}
	if err = r.finish(turn{ID: "first", Status: "completed"}); err != nil {
		t.Fatal(err)
	}
	checkFileCount("show", 1, "sealed_patch")
	// Seed an apply receipt for the old baseline without applying the job
	// change to the source snapshot already queued above.
	project, err := outputProject("p")
	if err != nil {
		t.Fatal(err)
	}
	snapWriteTest(t, filepath.Join(project, "apply-log.jsonl"), "{\"job\":\"p/refresh\",\"host\":\"local\",\"run_id\":\"fixture\",\"repo\":\"source\",\"turn\":1}\n")

	if question, refreshErr := r.refreshBeforeTurn(); question || refreshErr != nil {
		report, _ := readTurnReport(ctx, r.dir, r.s.LastCompleted)
		t.Logf("report: %s", report)
		t.Fatalf("clean refresh: question=%v, error=%v", question, refreshErr)
	}
	data, err := os.ReadFile(filepath.Join(prep.Source, "upstream"))
	if err != nil || string(data) != "new baseline\n" {
		t.Fatalf("upstream = %q, %v", data, err)
	}
	data, err = os.ReadFile(filepath.Join(prep.Source, "job"))
	if err != nil || string(data) != "job change\n" {
		t.Fatalf("job = %q, %v", data, err)
	}
	base, err := readJobBaseline(work)
	if err != nil || base.Snapshot == initial || base.FromTurn != 2 {
		t.Fatalf("baseline = %+v, %v", base, err)
	}
	if out := cliOutput(t, 0, nil, f.cx, "ls", "--all"); !strings.Contains(string(out), string(base.Snapshot)[:12]) || strings.Contains(string(out), "source=1") {
		t.Fatalf("listing = %s", out)
	}
	if err = r.finish(turn{ID: "second", Status: "completed"}); err != nil {
		t.Fatal(err)
	}
	if patch := string(cliOutput(t, 0, nil, f.cx, "patch", "--full", "local:"+id)); strings.Contains(patch, "+new baseline") || !strings.Contains(patch, "+job change") || !strings.Contains(patch, "# since turn 2\n") {
		t.Fatalf("patch = %s", patch)
	}

	if patch := string(cliOutput(t, 0, nil, f.cx, "patch", "--full", "--turn", "1", "--since-turn", "1", "local:"+id)); !strings.Contains(patch, "+job change") {
		t.Fatalf("historical patch = %s", patch)
	}
	cliOutput(t, 0, nil, f.cx, "apply", "local:"+id)
	data, err = os.ReadFile(filepath.Join(source, "job"))
	if err != nil || string(data) != "job change\n" {
		t.Fatalf("applied job = %q, %v", data, err)
	}
	snapWriteTest(t, filepath.Join(prep.Source, "later"), "later job change\n")
	if err = r.finish(turn{ID: "third", Status: "completed"}); err != nil {
		t.Fatal(err)
	}
	if patch := string(cliOutput(t, 0, nil, f.cx, "patch", "--full", "local:"+id)); !strings.Contains(patch, "# since turn 3\n") || !strings.Contains(patch, "+later job change") || strings.Contains(patch, "+job change") {
		t.Fatalf("same-baseline incremental patch = %s", patch)
	}
	if patch := string(cliOutput(t, 0, nil, f.cx, "patch", "--full", "--since-turn", "1", "local:"+id)); !strings.Contains(patch, "# since turn 2\n") || !strings.Contains(patch, "+job change") || !strings.Contains(patch, "+later job change") {
		t.Fatalf("cumulative patch on refreshed baseline = %s", patch)
	}
	// Keep this applied change out of the next source snapshot so the
	// conflict case still includes a carry-forward change.
	if err = os.Remove(filepath.Join(source, "job")); err != nil {
		t.Fatal(err)
	}
	snapWriteTest(t, filepath.Join(prep.Source, "conflict"), "job version\n")
	snapWriteTest(t, filepath.Join(source, "conflict"), "upstream version\n")
	cliOutput(t, 0, nil, f.cx, "refresh", "local:"+id)
	if question, refreshErr := r.refreshBeforeTurn(); !question || refreshErr != nil {
		t.Fatalf("conflicting refresh: question=%v, error=%v", question, refreshErr)
	}
	report, err := readTurnReport(ctx, r.dir, r.s.LastCompleted)
	if err != nil || r.s.State != "waiting_input" || !strings.HasPrefix(string(report), "STATUS: QUESTION") || !strings.Contains(string(report), "source/conflict") {
		t.Fatalf("status = %s, report = %s, error = %v", r.s.State, report, err)
	}
	data, err = os.ReadFile(filepath.Join(prep.Source, "conflict"))
	if err != nil || !strings.Contains(string(data), "<<<<<<<") {
		t.Fatalf("conflict markers = %q, %v", data, err)
	}
	conflicted, err := readJobBaseline(work)
	if err != nil {
		t.Fatal(err)
	}
	snapWriteTest(t, filepath.Join(source, "upstream"), "later upstream\n")
	wanted, _, err := Freeze(ctx, source, FreezeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	cliOutput(t, 0, nil, f.cx, "refresh", "local:"+id, source)
	if question, refreshErr := r.refreshBeforeTurn(); !question || refreshErr != nil {
		t.Fatalf("unresolved refresh: question=%v, error=%v", question, refreshErr)
	}
	report, err = readTurnReport(ctx, r.dir, r.s.LastCompleted)
	note := "Active snapshot: " + string(conflicted.Snapshot) + ". Refresh to " + string(wanted) + " failed."
	if err != nil || !strings.Contains(string(report), note) || !strings.Contains(string(report), "validate captured index during preflight") {
		t.Fatalf("failed refresh report = %q, %v", report, err)
	}
	after, err := readJobBaseline(work)
	if err != nil || after.Snapshot != conflicted.Snapshot || after.FromTurn != conflicted.FromTurn {
		t.Fatalf("failed refresh changed baseline: %+v, %v", after, err)
	}
	unchanged, err := os.ReadFile(filepath.Join(prep.Source, "conflict"))
	if err != nil || string(unchanged) != string(data) {
		t.Fatalf("failed refresh changed conflict markers: %q, %v", unchanged, err)
	}
	// Recover the inbox from disk before sending fresh instructions.
	closeBestEffort(r.inbox.tail)
	r.inbox = nil
	capture := new(refreshTurnCapture)
	r.turns = capture
	r.slot, err = os.CreateTemp(t.TempDir(), "slot")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.releaseSlot)
	if err = r.input("inspect the previous baseline", "followup", false); err != nil {
		t.Fatal(err)
	}
	if len(capture.input) != 2 || !strings.Contains(capture.input[0]["text"].(string), note) || capture.input[1]["text"] != "inspect the previous baseline" {
		t.Fatalf("follow-up input = %v", capture.input)
	}
	if err = r.finish(turn{ID: "followup", Status: "completed", Items: []item{{Type: "agentMessage", Text: "STATUS: DONE\n\ninspected"}}}); err != nil {
		t.Fatal(err)
	}
	report, err = readTurnReport(ctx, r.dir, "followup")
	if err != nil || !strings.HasPrefix(string(report), "STATUS: DONE\n\n"+note) || !strings.Contains(string(report), "inspected") {
		t.Fatalf("follow-up report = %q, %v", report, err)
	}
	progress, err := os.ReadFile(filepath.Join(r.dir, "progress.log"))
	if err != nil || !strings.Contains(string(progress), "refresh/baseline\t"+note) {
		t.Fatalf("missing baseline at turn start: %q, %v", progress, err)
	}
	snapWriteTest(t, filepath.Join(prep.Source, "conflict"), "upstream version\n")
	cliOutput(t, 0, nil, "git", "-C", prep.Source, "add", "conflict")
	cliOutput(t, 0, nil, f.cx, "refresh", "local:"+id, source)
	if question, retryErr := r.refreshBeforeTurn(); question || retryErr != nil {
		t.Fatalf("retry after resolving conflict: question=%v, error=%v", question, retryErr)
	}
	if active, activeErr := currentJobBaseline(work); activeErr != nil || active.Snapshot != wanted || r.outstandingRefreshNote() != "" {
		t.Fatalf("retried baseline = %s, note = %q, error = %v", active.Snapshot, r.outstandingRefreshNote(), activeErr)
	}
}
