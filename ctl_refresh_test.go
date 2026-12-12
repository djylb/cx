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
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(f.home, "config"))
	root := t.TempDir()
	source, library := filepath.Join(root, "source"), filepath.Join(root, "library")
	snapWriteTest(t, filepath.Join(source, "upstream"), "old\n")
	snapWriteTest(t, filepath.Join(source, "conflict"), "old\n")
	snapWriteTest(t, filepath.Join(library, "upstream"), "old\n")
	for _, repo := range []string{source, library} {
		cliOutput(t, 0, nil, "git", "-C", repo, "init", "-q")
		cliOutput(t, 0, nil, "git", "-C", repo, "add", "--all")
		cliOutput(t, 0, nil, "git", "-C", repo, "-c", "user.name=fixture", "-c", "user.email=fixture@example.invalid", "commit", "-qm", "baseline")
	}
	cliOutput(t, 0, nil, f.cx, "project", "init", "p", "--repo", source, "--repo", library)
	_, definition, err := resolveProject(ctx, source, "p")
	if err != nil {
		t.Fatal(err)
	}
	opts := FreezeOptions{Repositories: definition.Repositories}

	initial, manifest, err := Freeze(ctx, source, opts)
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
	fork := runner{ctx: ctx, root: os.Getenv("CXRUN_STATE"), c: config{Dir: prep.Source, ForkThread: "source-thread"}}
	ownerReady := make(chan struct{})
	go func() {
		defer close(ownerReady)
		r.prepareSnapshotProvenance(work)
	}()
	fork.prepareSnapshotProvenance("")
	<-ownerReady
	firstFile := snapshotProvenancePath(work, initial)
	firstHint := filepath.ToSlash(firstFile)
	if !strings.Contains(fork.provenanceNote, firstHint) || !strings.Contains(r.provenanceNote, firstHint) {
		t.Fatalf("concurrent starters missed shared provenance: owner=%q fork=%q", r.provenanceNote, fork.provenanceNote)
	}
	firstIdentity, err := os.Stat(firstFile)
	if err != nil {
		t.Fatal(err)
	}
	fork.provenanceNote = ""
	readProvenance := func(want SnapshotID) []snapshotRepositoryProvenance {
		t.Helper()
		var view snapshotProvenance
		if readErr := readJSON(snapshotProvenancePath(work, want), &view); readErr != nil {
			t.Fatal(readErr)
		}
		if view.Snapshot != want || len(view.Repositories) != 2 {
			t.Fatalf("active snapshot provenance = %+v, want %s with two repositories", view, want)
		}
		return view.Repositories
	}
	oldProvenance := readProvenance(initial)
	for _, repo := range oldProvenance {
		if repo.History != "none" || repo.SourceHead == nil || *repo.SourceHead == repo.FrozenOID {
			t.Fatalf("invalid history-free provenance %+v", repo)
		}
		cliOutput(t, 128, nil, "git", "-C", filepath.Join(filepath.Dir(prep.Source), repo.Path), "cat-file", "-t", *repo.SourceHead)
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
	snapWriteTest(t, filepath.Join(library, "upstream"), "new library baseline\n")
	cliOutput(t, 0, nil, f.cx, "refresh", "--timeout", "0", "local:"+id)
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
	refreshed := readProvenance(base.Snapshot)
	for i, repo := range refreshed {
		if repo.Path != oldProvenance[i].Path || repo.FrozenTree == oldProvenance[i].FrozenTree || repo.FrozenOID == oldProvenance[i].FrozenOID {
			t.Fatalf("refresh retained stale provenance: %+v", repo)
		}
	}
	refreshedHint := filepath.ToSlash(snapshotProvenancePath(work, base.Snapshot))
	if !strings.Contains(r.provenanceNote, refreshedHint) {
		t.Fatalf("refresh retained stale provenance hint: %q", r.provenanceNote)
	}
	fork.updateSnapshotProvenance()
	if !strings.Contains(fork.provenanceNote, refreshedHint) {
		t.Fatalf("fork retained stale provenance after owner refresh: %q", fork.provenanceNote)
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
	conflictID, _, err := Freeze(ctx, source, opts)
	if err != nil {
		t.Fatal(err)
	}
	provenanceFile := snapshotProvenancePath(work, conflictID)
	if err = os.MkdirAll(provenanceFile, 0700); err != nil {
		t.Fatal(err)
	}
	cliOutput(t, 0, nil, f.cx, "refresh", "--timeout", "0", "local:"+id)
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
	if conflicted.Snapshot != conflictID || conflicted.Question == "" {
		t.Fatalf("conflicting baseline was not installed: %+v", conflicted)
	}
	stored, _, err := loadJobStatus(r.dir)
	if err != nil {
		t.Fatal(err)
	}
	if stored.State != "waiting_input" || stored.LastCompleted != r.s.LastCompleted ||
		r.inbox.acks[r.inbox.lastRefresh.Seq].Result != "delivered" || r.outstandingRefreshNote() != "" {
		t.Fatalf("provenance failure changed refresh delivery: %+v, note=%q", stored, r.outstandingRefreshNote())
	}
	if strings.Contains(r.provenanceNote, snapshotProvenanceFilename) || !strings.Contains(r.provenanceNote, string(conflicted.Snapshot)) || !strings.Contains(r.provenanceNote, "temporarily unavailable") {
		t.Fatalf("provenance failure retained a stale hint: %q", r.provenanceNote)
	}
	closeBestEffort(r.inbox.tail)
	r.inbox = nil
	if question, refreshErr := r.refreshBeforeTurn(); question || refreshErr != nil || r.s.Finished != stored.Finished {
		t.Fatalf("conflicting refresh repeated: question=%v, error=%v, finished=%d", question, refreshErr, r.s.Finished)
	}
	snapWriteTest(t, filepath.Join(source, "upstream"), "later upstream\n")
	wanted, _, err := Freeze(ctx, source, opts)
	if err != nil {
		t.Fatal(err)
	}
	cliOutput(t, 0, nil, f.cx, "refresh", "--timeout", "0", "local:"+id, source)
	if question, refreshErr := r.refreshBeforeTurn(); !question || refreshErr != nil {
		t.Fatalf("unresolved refresh: question=%v, error=%v", question, refreshErr)
	}
	report, err = readTurnReport(ctx, r.dir, r.s.LastCompleted)
	note := "Active snapshot: " + string(conflicted.Snapshot) + ". Refresh to " + string(wanted) + " failed."
	if err != nil || !strings.Contains(string(report), note) || !strings.Contains(string(report), "validate captured index during preflight") {
		t.Fatalf("failed refresh report = %q, %v", report, err)
	}
	if ack := r.inbox.acks[r.inbox.lastRefresh.Seq]; ack.Result != "failed" || !strings.Contains(ack.Detail, note) {
		t.Fatalf("failed refresh ack = %+v; the controller reads its detail", ack)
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
	if err = os.Remove(provenanceFile); err != nil {
		t.Fatal(err)
	}
	if err = r.input("inspect the previous baseline", "followup", false); err != nil {
		t.Fatal(err)
	}
	if len(capture.input) != 2 || !strings.Contains(capture.input[0]["text"].(string), note) || capture.input[1]["text"] != "inspect the previous baseline" {
		t.Fatalf("follow-up input = %v", capture.input)
	}
	if !strings.Contains(capture.input[0]["text"].(string), filepath.ToSlash(provenanceFile)) || r.provenanceNote != "" {
		t.Fatalf("refresh pointer did not deliver once: %v, pending=%q", capture.input, r.provenanceNote)
	}
	readProvenance(conflicted.Snapshot)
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
	cliOutput(t, 0, nil, f.cx, "refresh", "--timeout", "0", "local:"+id, source)
	if question, retryErr := r.refreshBeforeTurn(); question || retryErr != nil {
		t.Fatalf("retry after resolving conflict: question=%v, error=%v", question, retryErr)
	}
	active, err := currentJobBaseline(work)
	if err != nil {
		t.Fatalf("read baseline after retry: %v", err)
	}
	if note := r.outstandingRefreshNote(); active.Snapshot != wanted || note != "" {
		t.Fatalf("retried baseline = %s, want %s, note = %q", active.Snapshot, wanted, note)
	}
	readProvenance(wanted)
	readProvenance(base.Snapshot)
	readProvenance(initial)
	if current, statErr := os.Stat(firstFile); statErr != nil || !os.SameFile(firstIdentity, current) {
		t.Fatalf("earlier provenance file was replaced: %v", statErr)
	}
}
