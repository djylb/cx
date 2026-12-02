package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestApplySealedTurns(t *testing.T) {
	f := newControllerFixture(t)
	root, src, prompt := runnerFixture(t)
	t.Setenv("CLAUDE_CODE_HOST_SESSION_ID", "local_x")
	t.Setenv("FIXMODE", "sealed-patches")
	t.Setenv("CX_POLICY_DIR", f.home)
	t.Setenv("CX_CONTEXT_DIR", t.TempDir())
	t.Setenv("FIXPROMPT", "Fixture\n"+jobToolsNote+strings.TrimRight(sandboxNote, "\n")+"\n\nInclude the Git commit trailer Changeset: selected in every commit for this job.\n\ntask")
	if err := os.WriteFile(filepath.Join(f.home, "preamble.md"), []byte("Fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GIT_AUTHOR_NAME", "fixture")
	t.Setenv("GIT_COMMITTER_NAME", "fixture")
	t.Setenv("GIT_AUTHOR_EMAIL", "fixture@example.invalid")
	t.Setenv("GIT_COMMITTER_EMAIL", "fixture@example.invalid")
	git := func(args ...string) []byte {
		t.Helper()
		return cliOutput(t, 0, nil, "git", append([]string{"-C", src}, args...)...)
	}
	read := func(name string) []byte {
		t.Helper()
		b, err := os.ReadFile(filepath.Join(src, name))
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	git("init", "--quiet")
	for _, name := range []string{"a", "undo"} {
		if err := os.WriteFile(filepath.Join(src, name), []byte("base\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	git("add", ".")
	git("commit", "-qm", "base")
	const id = "local:p/rounds"
	cliOutput(t, 0, nil, f.cx, "run", "local", src, "rounds", prompt, "--sync", "--idle-exit", "2m", "--changeset", "selected")
	defer cliOutput(t, 0, nil, f.cx, "close", id)
	cliOutput(t, 0, nil, f.cx, "result", id, "--wait", "--turn", "1", "--timeout", "2m")
	sealed := filepath.Join(root, ".work", "p", "rounds", "result", "turn-1")

	patch := cliOutput(t, 0, nil, f.cx, "patch", id, "--turn", "1", "--full")
	first := cliOutput(t, 0, nil, f.cx, "patch", id, "--turn", "1", "--full", "--incremental")
	if !bytes.Equal(first, patch) || !bytes.Contains(first, []byte("+round 1\n")) {
		t.Fatalf("first incremental patch: %s\ncumulative: %s", first, patch)
	}
	appliedOutput, hotspotNotice := cliStreams(t, 0, nil, f.cx, "apply", id)
	if !strings.Contains(hotspotNotice, "hotspot check skipped: no project definition") ||
		strings.Contains(hotspotNotice, "no such file") || !bytes.Contains(appliedOutput, []byte("ready for review")) {
		t.Fatalf("standalone apply: %s; diagnostics: %s", appliedOutput, hotspotNotice)
	}
	git("commit", "-qm", "first turn")
	before := read(".git/index")
	// Use the low-level node entry that bypasses the controller's say preflight.
	cliOutput(t, 0, nil, f.cx, "node", "say", "--job", "p/rounds", "second round")
	cliOutput(t, 0, nil, f.cx, "result", id, "--wait", "--turn", "2", "--timeout", "2m")
	second := cliOutput(t, 0, nil, f.cx, "patch", id, "--full")
	for _, want := range []string{"# since turn 2\n", "-round 1\n+round 2\n", "-round 1\n+base\n", "+++ b/new"} {
		if !bytes.Contains(second, []byte(want)) {
			t.Fatalf("incremental patch is missing %q: %s", want, second)
		}
	}

	cumulative := cliOutput(t, 0, nil, f.cx, "patch", id, "--turn", "2", "--since-turn", "1", "--full")
	if !bytes.Contains(cumulative, []byte("# since turn 1\n")) || !bytes.Contains(cumulative, []byte("-base\n+round 2\n")) {
		t.Fatalf("explicit cumulative patch: %s", cumulative)
	}

	t.Run("selective historical range", func(t *testing.T) { checkSelectiveApply(t, f, src, id) })

	checkConflict := func(args ...string) {
		t.Helper()
		out, diag := cliStreams(t, 1, nil, f.cx, append([]string{"apply", id, "--since-turn", "1"}, args...)...)
		for _, want := range []string{"/a", "--since-turn", "cx rebase"} {
			if !strings.Contains(diag, want) {
				t.Fatalf("missing %q in conflict diagnostics: %s", want, diag)
			}
		}
		if bytes.Contains(out, []byte("ready for review")) {
			t.Fatalf("misleading conflict output: %s", out)
		}
	}
	checkConflict()
	if !bytes.Equal(read(".git/index"), before) || string(read("a")) != "round 1\n" || string(read("undo")) != "round 1\n" {
		t.Fatal("cumulative conflicting apply changed index or worktree")
	}
	if _, err := os.Stat(filepath.Join(src, "new")); !os.IsNotExist(err) {
		t.Fatalf("cumulative conflicting apply wrote an unrelated patch hunk: %v", err)
	}
	checkConflict("--allow-conflicts")
	if a := read("a"); !bytes.Contains(a, []byte("<<<<<<<")) || !bytes.Contains(a, []byte("=======")) || !bytes.Contains(a, []byte(">>>>>>>")) {
		t.Fatalf("expected Git conflict markers: %s", a)
	}
	if len(git("ls-files", "--unmerged", "a")) == 0 || string(read("new")) != "round 2\n" {
		t.Fatal("opt-in merge failed to write unmerged index or clean file")
	}
	git("reset", "--hard", "HEAD")
	cliOutput(t, 0, nil, f.cx, "project", "init", "p", "--repo", src)
	_, hotspotNotice = cliStreams(t, 0, nil, f.cx, "apply", id)
	if !strings.Contains(hotspotNotice, `hotspot check skipped: project "p" has no module table configured`) {
		t.Fatal(hotspotNotice)
	}
	if string(read("a")) != "round 2\n" || string(read("undo")) != "base\n" || string(read("new")) != "round 2\n" {
		t.Fatal("second turn application differs from sealed workspace")
	}
	if len(git("ls-files", "--unmerged")) != 0 {
		t.Fatal("second turn left conflicts")
	}

	cliOutput(t, 0, nil, f.cx, "apply", id, "--repo", filepath.Base(src))
	if got := cliOutput(t, 0, nil, f.cx, "patch", id, "--full"); !bytes.Contains(got, []byte("# since turn 3\n")) || bytes.Contains(got, []byte("diff --git")) {
		t.Fatalf("fully applied patch: %s", got)
	}

	listing := cliOutput(t, 0, nil, f.cx, "ls", id, "--json")
	var applied struct {
		Turns map[string]int64 `json:"applied_turn"`
	}
	if err := json.Unmarshal(listing, &applied); err != nil || applied.Turns[filepath.Base(src)] != 2 {
		t.Fatalf("applied turn from actual apply log: %s (%v)", listing, err)
	}

	if err := os.Rename(sealed, sealed+".fixture-backup"); err != nil {
		t.Fatal(err)
	}
	_, ref, err := resultMarkerSnapshot("local", "p/rounds")
	if err != nil {
		t.Fatal(err)
	}
	cached, err := resultDest("local", "p/rounds", ref.Generation, "1")
	if err != nil {
		t.Fatal(err)
	}
	if err = os.RemoveAll(cached); err != nil {
		t.Fatal(err)
	}
	_, diag := cliStreams(t, 44, nil, f.cx, "patch", id, "--turn", "2", "--incremental")
	if !strings.Contains(diag, "Sealed turn 1 is unavailable") {
		t.Fatalf("missing prior turn diagnostic: %s", diag)
	}
}

func checkSelectiveApply(t *testing.T, f controllerFixture, src, job string) {
	target, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cliOutput(t, 0, nil, "git", "clone", "-q", src, target)
	git := func(args ...string) string {
		t.Helper()
		return string(cliOutput(t, 0, nil, "git", append([]string{"-C", target}, args...)...))
	}
	git("reset", "--hard", "HEAD^")
	snapWriteTest(t, filepath.Join(target, "unrelated"), "already staged\n")
	snapWriteTest(t, filepath.Join(target, "a"), "local staged\n")
	git("add", "a", "unrelated")
	snapWriteTest(t, filepath.Join(target, "a"), "local worktree\n")
	snapWriteTest(t, filepath.Join(target, "new"), "local untracked\n")
	apply := func(code int, args ...string) string {
		t.Helper()
		_, diag := cliStreams(t, code, nil, f.cx, append([]string{"apply", job, target}, args...)...)
		return diag
	}
	project, err := projectOutputPath("p")
	if err != nil {
		t.Fatal(err)
	}
	log := filepath.Join(project, "apply-log.jsonl")
	before := applyIndexBytes(t, log)
	beforeIndex := applyIndexBytes(t, filepath.Join(target, ".git", "index"))
	for _, tc := range []struct {
		keep []string
		want string
	}{
		{[]string{"*.go"}, "not a changed file"},
		{[]string{"a", "--keep-path", "undo"}, "every changed file"},
	} {
		args := []string{"--since-turn", "1", "--turn", "1", "--keep-path"}
		if diag := apply(1, append(args, tc.keep...)...); !strings.Contains(diag, tc.want) {
			t.Fatal(diag)
		}
	}
	if diag := apply(2, "--since-turn", "2", "--turn", "1"); !strings.Contains(diag, "--since-turn") {
		t.Fatal(diag)
	}
	if !bytes.Equal(before, applyIndexBytes(t, log)) || !bytes.Equal(beforeIndex, applyIndexBytes(t, filepath.Join(target, ".git", "index"))) {
		t.Fatal("invalid selection mutated the checkout or its receipts")
	}
	// Pre-existing unresolved entries cannot be represented by a result tree.
	blob := strings.TrimSpace(git("rev-parse", "HEAD:a"))
	stages := "0 " + strings.Repeat("0", len(blob)) + "\ta\x00" + "100644 " + blob + " 2\ta\x00"
	cliOutput(t, 0, []byte(stages), "git", "-C", target, "update-index", "-z", "--index-info")
	conflictIndex := applyIndexBytes(t, filepath.Join(target, ".git", "index"))
	apply(1, "--turn", "1", "--incremental", "--keep-path", "a")
	if !bytes.Equal(before, applyIndexBytes(t, log)) || !bytes.Equal(conflictIndex, applyIndexBytes(t, filepath.Join(target, ".git", "index"))) {
		t.Fatal("unresolved target was modified or recorded")
	}
	if err := os.WriteFile(filepath.Join(target, ".git", "index"), beforeIndex, 0600); err != nil {
		t.Fatal(err)
	}
	apply(0, "--since-turn", "1", "--turn", "1", "--keep-path", "a")
	if git("show", ":undo") != "round 1\n" {
		t.Fatal("range did not stop at the requested historical turn")
	}
	first := applyIndexBytes(t, log)
	apply(0, "--turn", "1", "--incremental", "--keep-path", "a")
	if !bytes.Equal(first, applyIndexBytes(t, log)) {
		t.Fatal("pinned retry duplicated a selective receipt")
	}
	// Neither the kept file nor untracked additions are blanket exclusions for
	// the next turn. Overlap on a blocks an unfiltered retry before any write.
	if diag := apply(1); !strings.Contains(diag, "overlapping staged and unstaged changes: a") ||
		!bytes.Equal(first, applyIndexBytes(t, log)) {
		t.Fatalf("expected atomic preflight rejection: %s", diag)
	}
	apply(0, "--keep-path", "a", "--keep-path", "new")
	if got := git("show", ":undo"); got != "base\n" {
		t.Fatalf("next range failed to restore undo: %q", got)
	}
	if git("show", ":a") != "local staged\n" || string(applyIndexBytes(t, filepath.Join(target, "a"))) != "local worktree\n" ||
		string(applyIndexBytes(t, filepath.Join(target, "new"))) != "local untracked\n" || git("ls-files", "--", "new") != "" ||
		git("show", ":unrelated") != "already staged\n" {
		t.Fatal("apply touched kept or unrelated paths")
	}
	second := applyIndexBytes(t, log)
	apply(0, "--keep-path", "new", "--keep-path", "a")
	if !bytes.Equal(second, applyIndexBytes(t, log)) {
		t.Fatal("default retry changed selective receipts")
	}
	var listing struct{ Applications []appliedRepo }
	if err := json.Unmarshal(cliOutput(t, 0, nil, f.cx, "ls", "--all", "--changeset", "selected", "--json"), &listing); err != nil {
		t.Fatal(err)
	}
	var facts []appliedRepo
	for _, fact := range listing.Applications {
		if fact.Source == target {
			facts = append(facts, fact)
		}
	}
	if len(facts) != 2 || facts[0].Turn != 1 || !slices.Equal(facts[0].KeptPaths, []string{"a"}) ||
		facts[1].Turn != 2 || facts[1].SinceTurn != 2 || !slices.Equal(facts[1].KeptPaths, []string{"a", "new"}) ||
		!slices.Equal(facts[1].AppliedPaths, []string{"undo"}) || facts[1].ResultTree != strings.TrimSpace(git("write-tree")) {
		t.Fatalf("selective changeset facts: %+v", facts)
	}
}

func TestPatchRangeUsesRegisteredGeneration(t *testing.T) {
	f := newControllerFixture(t)
	src := filepath.Join(f.home, "repo")
	cliOutput(t, 0, nil, "git", "init", "-q", src)
	snapWriteTest(t, filepath.Join(src, "value"), "base\n")
	cliOutput(t, 0, nil, "git", "-C", src, "add", "value")
	cliOutput(t, 0, nil, "git", "-C", src, "-c", "user.name=fixture", "-c", "user.email=fixture@invalid", "commit", "-qm", "base")

	const id = "p/replaced"
	run := func(value string) {
		t.Helper()
		cliOutput(t, 0, nil, f.cx, "run", "local", src, "replaced", "--sync", "--cmd", "--", "sh", "-c", `echo "$1" > value`, "fixture", value)
		cliOutput(t, 0, nil, f.cx, "wait", "local:"+id, "--timeout", "30s")
	}
	run("older")
	marker, old, err := resultMarkerSnapshot("local", id)
	if err != nil {
		t.Fatal(err)
	}
	if old.Generation == "" {
		t.Fatalf("missing old generation: %+v", old)
	}
	cliOutput(t, 0, nil, f.cx, "clean", "local:"+id)
	if err := writeJSON(marker, old); err != nil {
		t.Fatal(err)
	}
	if out := cliOutput(t, 0, nil, f.cx, "patch", "local:"+id, "--turn", "1", "--repo", "repo", "--full"); !bytes.Contains(out, []byte("+older\n")) {
		t.Fatalf("historical lookup after node cleanup: %s", out)
	}
	run("newer")
	for _, tc := range []struct {
		flags []string
		want  string
	}{
		{nil, "older"},
		{[]string{"--since-turn", "1"}, "newer"},
		{[]string{"--incremental"}, "newer"},
		{[]string{"--refresh"}, "newer"},
		{[]string{"--since-turn", "1", "--refresh"}, "newer"},
	} {
		// A different controller replaced the job. This controller's last
		// observation still points at the immutable older generation.
		if err := writeJSON(marker, old); err != nil {
			t.Fatal(err)
		}
		args := append([]string{"patch", "local:" + id, "--turn", "1", "--repo", "repo", "--full"}, tc.flags...)
		if out := cliOutput(t, 0, nil, f.cx, args...); !bytes.Contains(out, []byte("+"+tc.want+"\n")) {
			t.Fatalf("%v selected the wrong generation: %s", args, out)
		}
	}
	if err := writeJSON(marker, old); err != nil {
		t.Fatal(err)
	}
	cliOutput(t, 0, nil, f.cx, "apply", "local:"+id, "--turn", "1", "--since-turn", "1", "--repo", "repo")
	if actual := string(cliOutput(t, 0, nil, "git", "-C", src, "show", ":value")); actual != "newer\n" {
		t.Fatalf("applied the wrong generation: %q", actual)
	}
}

func TestListAppliedTurns(t *testing.T) {
	f := newControllerFixture(t)
	dir := filepath.Join(f.home, "state", "p", "applied")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := writeFixtureStatus(dir, status{Job: "applied", RunID: "current", Project: "p", State: "done", Session: "fixture"}); err != nil {
		t.Fatal(err)
	}
	project, err := outputProject("p")
	if err != nil {
		t.Fatal(err)
	}
	log := `{"host":"local","job":"p/applied","run_id":"previous","repo":"app","turn":5}
{"host":"local","job":"p/applied","run_id":"current","repo":"app","turn":3}
{"host":"local","job":"p/applied","run_id":"current","repo":"lib","turn":2}
{"host":"local","job":"p/applied","run_id":"current","repo":"app","turn":1}
{"host":"another","job":"p/applied","run_id":"current","repo":"app","turn":9}
{"host":"local","job":"p/another","run_id":"other-job","repo":"app","turn":8}
`
	if err = os.WriteFile(filepath.Join(project, "apply-log.jsonl"), []byte(log), 0600); err != nil {
		t.Fatal(err)
	}
	table := cliOutput(t, 0, nil, f.cx, "ls", "local:p/applied")
	if !bytes.Contains(table, []byte("APPLIED TURN")) || !bytes.Contains(table, []byte("app=3,lib=2")) {
		t.Fatalf("applied turns missing from table: %s", table)
	}
	out := cliOutput(t, 0, nil, f.cx, "ls", "local:p/applied", "--json")
	var row struct {
		Applied map[string]int64 `json:"applied_turn"`
	}
	if err := json.Unmarshal(out, &row); err != nil || len(row.Applied) != 2 || row.Applied["app"] != 3 || row.Applied["lib"] != 2 {
		t.Fatalf("invalid applied turns: %s (%v)", out, err)
	}
}
