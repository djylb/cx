package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestIntegrateSealedModuleClaimsCLI(t *testing.T) {
	f := newControllerFixture(t)
	t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("FIXMODE", "sealed-patches")
	t.Setenv("CX_POLICY_DIR", f.home)
	snapWriteTest(t, filepath.Join(f.home, "preamble.md"), "")
	if err := os.Symlink(f.cx, filepath.Join(f.home, "codex")); err != nil {
		t.Fatal(err)
	}
	src := filepath.Join(f.home, "repo")
	snapWriteTest(t, filepath.Join(src, "a"), "base\n")
	snapWriteTest(t, filepath.Join(src, "undo"), "base\n")
	cliOutput(t, 0, nil, "git", "-C", src, "init", "-q")
	cliOutput(t, 0, nil, "git", "-C", src, "add", ".")
	cliOutput(t, 0, nil, "git", "-C", src, "-c", "user.name=fixture", "-c", "user.email=fixture@invalid", "commit", "-qm", "base")
	prompt := filepath.Join(f.home, "prompt")
	snapWriteTest(t, prompt, "task")
	declared := moduleWork{Modules: []string{"a", "undo"}}
	for _, name := range declared.Modules {
		declared.Definitions = append(declared.Definitions, moduleDefinition{Name: name, Paths: []string{name}})
	}
	fixtureRunner := runner{c: config{Work: &declared}}
	t.Setenv("FIXPROMPT", fixtureRunner.modulePreamble()+"\n\ntask")
	const id = "local:p/author"
	_, diag := cliStreams(t, 0, nil, f.cx, "run", "local", src, "author", prompt, "--project", "p",
		"--module", "a", "--module", "undo", "--sync", "--context", "none", "--no-tools")
	if !strings.Contains(diag, "project p has no definition") {
		t.Fatalf("expected single-repository fallback: %s", diag)
	}
	defer cliOutput(t, 0, nil, f.cx, "close", id)

	cliOutput(t, 0, nil, f.cx, "result", id, "--turn", "1", "--wait", "--timeout", "10s")
	patch := cliOutput(t, 0, nil, f.cx, "patch", id, "--turn", "1", "--full")
	if !bytes.Contains(patch, []byte("+round 1")) {
		t.Fatalf("sealed patch: %s", patch)
	}
	successor := []string{"submit", "local", src, "successor", "--module", "a", "--sync", "--cmd", "--", "sh", "-c", "sleep 60"}
	cliOutput(t, 15, nil, f.cx, successor...)
	const oid = "0123456789012345678901234567890123456789"
	integrate := []string{"integrate", id, "--turn", "1", "--revision", oid, "--module", "a"}
	cliOutput(t, 2, nil, f.cx, append(slices.Clone(integrate), "--run-id", "stale-registration")...)
	cliOutput(t, 44, nil, f.cx, "integrate", id, "--turn", "2", "--tree", oid, "--module", "a")
	cliOutput(t, 1, nil, f.cx, "integrate", id, "--turn", "1", "--tree", oid, "--module", "undeclared")
	receipt := cliOutput(t, 0, nil, f.cx, integrate...)
	var r integrationReceipt
	if err := json.Unmarshal(receipt, &r); err != nil || r.RunID == "" || r.TurnID != "first" || !slices.Equal(r.Modules, []string{"a"}) || r.Revision != oid {
		t.Fatalf("receipt=%s (%v)", receipt, err)
	}
	cliOutput(t, 0, nil, f.cx, successor...)
	defer cliOutput(t, 0, nil, f.cx, "close", "p/successor")
	cliOutput(t, 15, nil, f.cx, "submit", "local", src, "docs-overlap", "--module", "undo", "--cmd", "--", "true")
	cliOutput(t, 15, nil, f.cx, "say", id, "second round")
	cliOutput(t, 15, nil, f.cx, "resume", id)
	cliOutput(t, 15, nil, f.cx, "agent", "--continue", id, "second round")
	cliOutput(t, 1, nil, f.cx, "node", "say", "--job", "p/author", "second round")
	cliOutput(t, 1, nil, f.cx, "rpc", id, "turn/start")
	cliOutput(t, 0, nil, f.cx, "limits", id)
	if got := cliOutput(t, 0, nil, f.cx, "patch", id, "--turn", "1", "--full"); !bytes.Equal(got, patch) {
		t.Fatalf("sealed patch changed: %s", got)
	}
	cliOutput(t, 0, nil, f.cx, "close", "p/successor")
	ctx, cancel := fixtureContext(t)
	defer cancel()
	hs, err := loadEndpoints()
	if err != nil {
		t.Fatal(err)
	}
	// Capture the release before resuming the author and checking invalidation.
	clearClaimObservation(t, "p")
	var staleScan moduleClaimScan
	if _, err = staleScan.sampleForAdmission(ctx, hs, "p"); err != nil {
		t.Fatal(err)
	}
	if got := staleScan.nodes["local:p/author"].Released; !slices.Equal(got, []string{"a"}) {
		t.Fatalf("stale batch observation = %v", got)
	}

	cliOutput(t, 0, nil, f.cx, "say", id, "--op-id", "landed-follow", "second round")
	cliOutput(t, 0, nil, f.cx, "result", id, "--turn", "2", "--wait", "--timeout", "10s")
	if _, staleDiag := cliStreams(t, 1, nil, f.cx, "integrate", id, "--turn", "1", "--tree", oid, "--module", "undo"); !strings.Contains(staleDiag, "no longer the latest completed turn (turn 2)") {
		t.Fatal(staleDiag)
	}
	if got := cliOutput(t, 0, nil, f.cx, integrate...); !bytes.Equal(receipt, got) {
		t.Fatalf("historical retry: %s", got)
	}
	var h claimHistory
	got := cliOutput(t, 0, nil, f.cx, "integrate", id)
	if err = json.Unmarshal(got, &h); err != nil || len(h) != 2 || h[1].Action != "reacquired" || len(h.released()) != 0 {
		t.Fatalf("handoff history: %s (%v)", got, err)
	}
	staleRow := queuedJob{claimScan: &staleScan, Request: jobSubmission{Host: "local", ID: "p/stale-batch", moduleWork: moduleWork{Modules: []string{"a"}, Definitions: []moduleDefinition{{Name: "a", Paths: []string{"a"}}}}}}
	if err = queueJob(ctx, hs, staleRow, false, false, nil); !errors.Is(err, exitModuleConflict) {
		t.Fatalf("cached batch admitted a reacquired claim: %v", err)
	}

	cliOutput(t, 15, nil, f.cx, "submit", "local", src, "blocked-again", "--module", "a", "--cmd", "--", "true")
	cliOutput(t, 0, nil, f.cx, "integrate", id, "--turn", "2", "--tree", oid, "--module", "a")
	cliOutput(t, 0, nil, f.cx, "say", id, "--op-id", "landed-follow", "second round")
	info, err := getJobClaimInfo(ctx, hs["local"], "p/author")
	if err != nil || !slices.Equal(info.Released, []string{"a"}) {
		t.Fatalf("message retry reacquired claims: %+v (%v)", info, err)
	}
	cliOutput(t, 0, nil, f.cx, "resume", id)
	cliOutput(t, 0, nil, f.cx, "review", id, "--delivery", "detached", "--target", `{"type":"uncommittedChanges"}`)
	reviewHandoff := []string{"integrate", id, "--turn", "2", "--tree", strings.Repeat("b", 64), "--module", "undo"}
	if _, diag := cliStreams(t, 1, nil, f.cx, reviewHandoff...); !strings.Contains(diag, "completion event") {
		t.Fatal(diag)
	}
	cliOutput(t, 0, nil, f.cx, "rpc", id, "fixture/finish-review")
	cliOutput(t, 0, nil, f.cx, reviewHandoff...)
}

func TestIntegratedRunnerSuppressesAutonomousContinuation(t *testing.T) {
	dir := t.TempDir()
	s := status{RunID: "run", ModuleHandoff: true, Finished: 1, LastCompleted: "first", State: "waiting"}
	h := claimHistory{}
	if err := h.append(dir, integrationReceipt{Action: "integrated", RunID: s.RunID, integrationTarget: integrationTarget{Modules: []string{"a"}}}); err != nil {
		t.Fatal(err)
	}
	r := runner{dir: dir, s: s}
	if err := r.input("internal nudge", "continue", false); !errors.Is(err, errClaimsReleased) {
		t.Fatalf("internal continuation crossed handoff: %v", err)
	}
	if err := requireModuleClaims(dir, s, jobClaimInfo{Reacquire: true, ClaimVersion: 5}); !errors.Is(err, errClaimsReleased) {
		t.Fatalf("stale reactivation: %v", err)
	}
	if _, err := readClaimHistory(dir, "replacement"); err == nil || !strings.Contains(err.Error(), "invalid") {
		t.Fatalf("replacement inherited claim history: %v", err)
	}
}

func TestIntegrateRejectsLegacyOrUnsealedCLI(t *testing.T) {
	f := newControllerFixture(t)
	dir := filepath.Join(f.home, "state", "p", "legacy")
	s := status{Job: "legacy", Project: "p", Engine: "codex", RunID: "older", Finished: 1, State: "waiting", Turn: "first", LastCompleted: "first", TurnStatus: "completed"}
	if err := writeFixtureStatus(dir, s); err != nil {
		t.Fatal(err)
	}
	owner, err := lockPath(filepath.Join(dir, "owner.lock"), os.O_CREATE)
	if err != nil || owner == nil {
		t.Fatalf("fixture: %v", err)
	}
	defer closeBestEffort(owner)
	args := []string{"integrate", "local:p/legacy", "--turn", "1", "--tree", strings.Repeat("e", 64), "--module", "a"}
	if _, diag := cliStreams(t, 1, nil, f.cx, args...); !strings.Contains(diag, "updated runner") {
		t.Fatal(diag)
	}
	s.ModuleHandoff = true
	if err = writeFixtureStatus(dir, s); err != nil {
		t.Fatal(err)
	}
	if _, diag := cliStreams(t, 44, nil, f.cx, args...); !strings.Contains(diag, "not sealed") {
		t.Fatal(diag)
	}
	s.State, s.TurnStatus = "running", "inProgress"
	if err = writeFixtureStatus(dir, s); err != nil {
		t.Fatal(err)
	}
	if _, diag := cliStreams(t, 1, nil, f.cx, args...); !strings.Contains(diag, "job is busy (status running") {
		t.Fatal(diag)
	}
	s.State, s.TurnStatus = "done", "completed"
	if err = writeFixtureStatus(dir, s); err != nil {
		t.Fatal(err)
	}
	if _, diag := cliStreams(t, 1, nil, f.cx, args...); !strings.Contains(diag, "job is done and no longer holds module claims") {
		t.Fatal(diag)
	}
}
