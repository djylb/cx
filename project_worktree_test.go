package main

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// Another worktree of a member repository is not that member.
func TestResolveProjectMatchesWorktreePath(t *testing.T) {
	ctx, cancel := fixtureContext(t)
	defer cancel()
	base := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(base, "config"))
	main := filepath.Join(base, "main")
	other := filepath.Join(base, "other")
	run := func(dir string, args ...string) {
		t.Helper()
		cmd := exec.CommandContext(ctx, "git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "GIT_AUTHOR_NAME=f", "GIT_AUTHOR_EMAIL=f@example.invalid", "GIT_COMMITTER_NAME=f", "GIT_COMMITTER_EMAIL=f@example.invalid")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v %s", args, err, out)
		}
	}
	if err := os.MkdirAll(main, 0o700); err != nil {
		t.Fatal(err)
	}
	run(main, "init", "-q")
	run(main, "commit", "-q", "--allow-empty", "-m", "base")
	run(main, "worktree", "add", "-q", other)
	dir, err := projectDirectory()
	if err != nil {
		t.Fatal(err)
	}
	if err = os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	def := "[[repositories]]\npath = " + `"` + filepath.ToSlash(main) + `"` + "\n"
	if err = os.WriteFile(filepath.Join(dir, "demo.toml"), []byte(def), 0o600); err != nil {
		t.Fatal(err)
	}
	if name, _, resolveErr := resolveProject(ctx, main, ""); resolveErr != nil || name != "demo" {
		t.Fatalf("member: %q (%v)", name, resolveErr)
	}
	if name, _, resolveErr := resolveProject(ctx, other, ""); resolveErr != nil || name == "demo" {
		t.Fatalf("other worktree: %q (%v)", name, resolveErr)
	}
}

// A worktree of a member stands in for that member; the other members follow.
func TestProjectSnapshotFromMemberWorktree(t *testing.T) {
	ctx, cancel := fixtureContext(t)
	defer cancel()
	base := t.TempDir()
	app, lib, wt := filepath.Join(base, "app"), filepath.Join(base, "lib"), filepath.Join(base, "app-wt")
	run := func(dir string, args ...string) {
		t.Helper()
		cmd := exec.CommandContext(ctx, "git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "GIT_AUTHOR_NAME=f", "GIT_AUTHOR_EMAIL=f@example.invalid", "GIT_COMMITTER_NAME=f", "GIT_COMMITTER_EMAIL=f@example.invalid")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v %s", args, err, out)
		}
	}
	for _, d := range []string{app, lib} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
		run(d, "init", "-q")
		run(d, "commit", "-q", "--allow-empty", "-m", "base")
	}
	run(app, "worktree", "add", "-q", wt)
	repos, err := snapProjectRepos(ctx, canonicalPath(wt), []projectRepository{{Path: app}, {Path: lib}})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := repos[canonicalPath(wt)]; !ok || len(repos) != 2 {
		t.Fatalf("worktree did not stand in for its member: %v", repos)
	}
	if _, ok := repos[canonicalPath(lib)]; !ok {
		t.Fatalf("library member missing: %v", repos)
	}
}

func TestProjectReadonlyCommandFromLinkedWorktree(t *testing.T) {
	f := newControllerFixture(t)
	base := t.TempDir()
	app, wt, input := filepath.Join(base, "app"), filepath.Join(base, "linked"), filepath.Join(base, "data")
	snapWriteTest(t, filepath.Join(app, "source.txt"), "configured checkout\n")
	cliOutput(t, 0, nil, "git", "-C", app, "init", "-q")
	cliOutput(t, 0, nil, "git", "-C", app, "add", "--all")
	cliOutput(t, 0, nil, "git", "-C", app, "-c", "user.name=fixture", "-c", "user.email=fixture@invalid", "commit", "-qm", "base")
	cliOutput(t, 0, nil, "git", "-C", app, "worktree", "add", "-q", "--detach", wt)
	snapWriteTest(t, filepath.Join(wt, "source.txt"), "submitting checkout\n")
	snapWriteTest(t, filepath.Join(input, "nested", "fixture.txt"), "frozen input\n")
	cliOutput(t, 0, nil, f.cx, "project", "init", "p", "--repo", app, "--context", input)

	const command = `set -eu
test "$(cat source.txt)" = "submitting checkout"
fixture=../data/nested/fixture.txt
test "$(cat "$fixture")" = "frozen input"
# Privileged root may bypass mode bits. The test also inspects the modes.
if [ "$(id -u)" -ne 0 ] || [ ! -w "$fixture" ]; then
    if (printf changed >> "$fixture") 2>/dev/null; then exit 1; fi
    if (printf new > ../data/nested/new) 2>/dev/null; then exit 1; fi
    if (mkdir ../data/new) 2>/dev/null; then exit 1; fi
fi
printf writable > job-output.txt`
	cliOutput(t, 0, nil, f.cx, "run", "local", wt, "readonly-cmd", "--project", "p", "--cmd", "--timeout", "10s", "--", "sh", "-c", command)
	const job = "p/readonly-cmd"
	cliOutput(t, 0, nil, f.cx, "wait", job, "--timeout", "20s")

	work := filepath.Join(os.Getenv("CXRUN_STATE"), ".work", job, "work")
	dst := filepath.Join(work, "tree", "data")
	checkReadonlyMode(t, dst, filepath.Join(dst, "nested"), filepath.Join(dst, "nested", "fixture.txt"))
	cliOutput(t, 0, nil, f.cx, "clean", job)
	if _, err := os.Stat(work); !os.IsNotExist(err) {
		t.Fatalf("worktree after clean: %v", err)
	}
	cliOutput(t, 0, nil, f.cx, "run", "local", wt, "readonly-full-access", "--project", "p", "--sandbox", "danger-full-access", "--cmd", "--timeout", "10s", "--", "true")
	cliOutput(t, 0, nil, f.cx, "wait", "p/readonly-full-access", "--timeout", "20s")
	cliOutput(t, 0, nil, f.cx, "clean", "p/readonly-full-access")
}

func checkReadonlyMode(t *testing.T, paths ...string) {
	t.Helper()
	for _, path := range paths {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm()&0222 != 0 {
			t.Fatalf("context path %s is writable: %v", path, info.Mode())
		}
	}
}

func TestProjectReadonlySnapshot(t *testing.T) {
	t.Run("directory", func(t *testing.T) { testProjectReadonlySnapshot(t, false) })
	t.Run("git", func(t *testing.T) { testProjectReadonlySnapshot(t, true) })
}

func testProjectReadonlySnapshot(t *testing.T, gitContext bool) {
	t.Helper()
	f := newControllerFixture(t)
	ctx := snapTestCtx(t)
	base := t.TempDir()
	app, input := filepath.Join(base, "app"), filepath.Join(base, "data")
	snapWriteTest(t, filepath.Join(app, "source.txt"), "source\n")
	snapWriteTest(t, filepath.Join(input, "fixture.txt"), "frozen input\n")
	cliOutput(t, 0, nil, "git", "-C", app, "init", "-q")
	cliOutput(t, 0, nil, "git", "-C", app, "add", "--all")
	cliOutput(t, 0, nil, "git", "-C", app, "-c", "user.name=fixture", "-c", "user.email=fixture@invalid", "commit", "-qm", "base")
	if gitContext {
		snapWriteTest(t, filepath.Join(input, "fixture.txt"), "committed input\n")
		snapWriteTest(t, filepath.Join(input, ".gitignore"), "ignored.txt\n")
		cliOutput(t, 0, nil, "git", "-C", input, "init", "-q")
		cliOutput(t, 0, nil, "git", "-C", input, "add", "--all")
		cliOutput(t, 0, nil, "git", "-C", input, "-c", "user.name=fixture", "-c", "user.email=fixture@invalid", "commit", "-qm", "context history")
		snapWriteTest(t, filepath.Join(input, "fixture.txt"), "frozen input\n")
		snapWriteTest(t, filepath.Join(input, "ignored.txt"), "ignored worktree data\n")
		snapWriteTest(t, filepath.Join(input, ".git", "source-only"), "source metadata\n")
	}
	cliOutput(t, 0, nil, f.cx, "project", "init", "p", "--repo", app, "--context", input)
	_, sourceDiag := cliStreams(t, 2, nil, f.cx, "snapshot", input, "--project", "p")
	if !strings.Contains(sourceDiag, "is inside read-only project member") {
		t.Fatal(sourceDiag)
	}
	_, overlap := cliStreams(t, 2, nil, f.cx, "project", "init", "overlap", "--repo", app, "--context", app)
	if !strings.Contains(overlap, "overlaps project member") {
		t.Fatal(overlap)
	}
	_, diag := cliStreams(t, 2, nil, f.cx, "project", "init", "bad", "--repo", app, "--context", input, "--include", "data:fixture.txt")
	if !strings.Contains(diag, "cannot set integration_branch, publish, or include") {
		t.Fatal(diag)
	}
	state := os.Getenv("CXRUN_STATE")
	t.Setenv("CX_DEFAULT_HOST", "local")
	snapWriteTest(t, filepath.Join(f.home, ".config", "cx", "hosts.toml"), fmt.Sprintf("[hosts.local]\nstate = %q\n", state))
	nodeStore := filepath.Join(state, "snapshot")
	freeze := func() (SnapshotID, Manifest) {
		t.Helper()
		raw := cliOutput(t, 0, nil, f.cx, "snapshot", app, "--project", "p", "--with-history", "HEAD..HEAD")
		id := SnapshotID(strings.TrimSpace(string(raw)))
		m, _, err := snapManifest(nodeStore, string(id))
		if err != nil {
			t.Fatal(err)
		}
		return id, m
	}
	first, manifest := freeze()
	if len(manifest.Repositories) != 2 || manifest.Main != "app" || manifest.Version != 2 {
		t.Fatalf("unexpected snapshot layout: %+v", manifest)
	}
	legacy := manifest
	legacy.Version = 1
	if err := legacy.validate(); err == nil {
		t.Fatal("read-only snapshot uses the legacy manifest version")
	}

	repo := manifest.Repositories[1]
	if !repo.Readonly || repo.Path != "data" || repo.Head != nil || repo.History || repo.RepoID != snapSum([]byte(canonicalPath(input))) {
		t.Fatalf("unexpected read-only member: %+v", repo)
	}
	if !manifest.Repositories[0].History {
		t.Fatal("Git member lost its requested history")
	}
	prompt := filepath.Join(base, "prompt.txt")
	snapWriteTest(t, prompt, "inspect the fixture")
	for _, path := range []string{"../data", "../data/fixture.txt"} {
		_, diag := cliStreams(t, 2, nil, f.cx, "run", "local", app, "blocked", prompt, "--project", "p", "--snapshot", string(first), "--own", path)
		if !strings.Contains(diag, "snapshot member data is read-only") {
			t.Fatal(diag)
		}
	}
	_, def, err := resolveProject(ctx, app, "p")
	if err != nil {
		t.Fatal(err)
	}
	def.ModulesFile, def.ModulesRepo = "modules.json", "data"
	req := jobSubmission{Snapshot: first}
	if err = prepareModuleWork(ctx, &req, def, ctlOptions{modules: []string{"fixture"}}); err == nil || !strings.Contains(err.Error(), "snapshot member data is read-only") {
		t.Fatalf("module target: %v", err)
	}
	job := filepath.Join(state, ".work", "p", "readonly")
	prep, err := Materialize(ctx, job, manifest, nodeStore)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("CX_SNAPSHOT_STORE", nodeStore)
	t.Cleanup(func() {
		cleanup, cancel := fixtureContext(t)
		defer cancel()
		if releaseErr := releaseSnapshotWorktrees(cleanup, job); releaseErr != nil {
			t.Error(releaseErr)
		}
	})
	dst := filepath.Join(filepath.Dir(prep.Source), "data")
	checkContents := func(want string) {
		t.Helper()
		b, readErr := os.ReadFile(filepath.Join(dst, "fixture.txt"))
		if readErr != nil || string(b) != want {
			t.Fatalf("context file: %q (%v), want %q", b, readErr, want)
		}
	}
	checkContents("frozen input\n")
	g := snapGit{ctx: ctx, dir: dst}
	if gitDir, gitErr := g.get("rev-parse", "--absolute-git-dir"); gitErr != nil || gitDir != filepath.Join(dst, ".git") {
		t.Fatalf("context checkout Git directory: %q (%v)", gitDir, gitErr)
	}
	if gitContext {
		b, readErr := os.ReadFile(filepath.Join(dst, "ignored.txt"))
		if readErr != nil || string(b) != "ignored worktree data\n" {
			t.Fatalf("ignored context file: %q (%v)", b, readErr)
		}
		if _, statErr := os.Stat(filepath.Join(dst, ".git", "source-only")); !os.IsNotExist(statErr) {
			t.Fatalf("source Git metadata in checkout: %v", statErr)
		}
		if count, gitErr := g.get("rev-list", "--count", "HEAD"); gitErr != nil || count != "1" {
			t.Fatalf("context checkout history: %q (%v)", count, gitErr)
		}
	}
	r := runner{root: state, c: config{Dir: prep.Source, Engine: "codex", Sandbox: "workspace-write"}}
	params, err := r.codexThreadParams()
	if err != nil {
		t.Fatal(err)
	}
	profile, _ := params["config"].(fields)["permissions."+ownedPermissions].(fields)
	fs, _ := profile["filesystem"].(fields)
	if params["permissions"] != ownedPermissions || len(fs) != 2 || fs[":root"] != "read" || fs[canonicalPath(prep.Source)] != "write" {
		t.Fatalf("unexpected Codex permissions: %v", params)
	}

	// Claude uses the same scope and puts its implicit cwd write in job scratch.
	r.c.Engine, r.dir, r.c.Network = "claude", job, true
	cmd, _, err := (&claudeTurns{}).command(&r, []fields{{"type": "text", "text": "fixture"}})
	if err != nil {
		t.Fatal(err)
	}
	var settings struct {
		Sandbox struct {
			Filesystem struct{ AllowWrite []string }
		}
	}
	if err = json.Unmarshal([]byte(flagValue(cmd.Args, "--settings")), &settings); err != nil {
		t.Fatal(err)
	}
	allowed := settings.Sandbox.Filesystem.AllowWrite
	if cmd.Dir != filepath.Join(job, jobTempDir) || len(allowed) != 1 || allowed[0] != canonicalPath(prep.Source) {
		t.Fatalf("unexpected Claude permissions: %s %q", cmd.Dir, allowed)
	}

	// A refresh updates the context through the same private Git checkout.
	t.Setenv("CX_SNAPSHOT_STORE", filepath.Join(base, "controller-store"))
	snapWriteTest(t, filepath.Join(input, "fixture.txt"), "refreshed input\n")
	snapWriteTest(t, filepath.Join(input, "nested", "new.txt"), "new input\n")
	next, _ := freeze()
	t.Setenv("CX_SNAPSHOT_STORE", nodeStore)
	baseline := jobBaseline{refreshRequest: refreshRequest{Snapshot: next}, Request: "refresh-fixture", FromTurn: 1}
	fixture := filepath.Join(dst, "fixture.txt")
	// Block the HEAD update after the worktree has been installed.
	headLock := filepath.Join(dst, ".git", "HEAD.lock")
	snapWriteTest(t, headLock, "")
	_, err = refreshCheckout(ctx, job, baseline)
	if err == nil || !strings.Contains(err.Error(), "HEAD.lock") {
		t.Fatalf("refresh with locked HEAD: %v", err)
	}
	if err = os.Remove(headLock); err != nil {
		t.Fatal(err)
	}
	checkContents("frozen input\n")
	if _, err = os.Stat(filepath.Join(dst, "nested", "new.txt")); !os.IsNotExist(err) {
		t.Fatalf("new context file after rollback: %v", err)
	}
	checkReadonlyMode(t, dst, fixture)

	if _, err = refreshCheckout(ctx, job, baseline); err != nil {
		t.Fatal(err)
	}
	checkContents("refreshed input\n")
	checkReadonlyMode(t, dst, fixture, filepath.Join(dst, "nested"), filepath.Join(dst, "nested", "new.txt"))

	if err = os.Chmod(fixture, 0600); err != nil {
		t.Fatal(err)
	}
	snapWriteTest(t, fixture, "local change\n")
	snapWriteTest(t, filepath.Join(prep.Source, "source.txt"), "job change\n")
	result, err := Collect(ctx, job)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Repositories) != 1 || result.Repositories[0].Path != "app" {
		t.Fatalf("unexpected patch members: %+v", result.Repositories)
	}
}

func TestProjectReadonlyRejectsGitSettings(t *testing.T) {
	path := filepath.Join(t.TempDir(), "project.toml")
	for _, setting := range []string{`integration_branch = ""`, "publish = false", "include = []"} {
		snapWriteTest(t, path, "[[repositories]]\npath = '/data'\nreadonly = true\n"+setting+"\n")
		if _, err := decodeProject(path); err == nil || !strings.Contains(err.Error(), "read-only project member /data") {
			t.Errorf("%s: %v", setting, err)
		}
	}
}

func TestProjectIndependentStatusAndListings(t *testing.T) {
	f := newControllerFixture(t)
	t.Setenv("CX_PROJECT", "")
	app := filepath.Join(f.home, "app")
	cliOutput(t, 0, nil, "git", "init", "-q", app)
	t.Chdir(app)
	ssh := `#!/bin/sh
while [ "$1" != -- ]; do shift; done
shift 2
if [ "$#" -eq 0 ]; then exit 0; fi
exec sh -c "$1"
`
	writeCredentialFixture(t, filepath.Join(f.home, "ssh"), ssh, 0700)
	t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
	cfg := fmt.Sprintf("[hosts.linux]\nssh = 'linux'\ncx = %q\n", f.cx)
	snapWriteTest(t, filepath.Join(f.home, ".config", "cx", "hosts.toml"), cfg)
	cliOutput(t, 0, nil, f.cx, "exec", "local", "--project", "p", "--tag", "visible", "--wait", "--", "true")

	check := func() {
		t.Helper()
		for _, args := range [][]string{
			{"status", "linux", "--json"},
			{"ls", "--host", "linux", "--all", "--json"},
			{"overview", "--all", "--json"},
			{"status", "linux:p/visible"},
		} {
			got := cliOutput(t, 0, nil, f.cx, args...)
			if !strings.Contains(string(got), `"job":"visible"`) {
				t.Fatalf("%v: %s", args, got)
			}
		}
	}
	check()
	for _, project := range []string{"p", "q"} {
		cliOutput(t, 0, nil, f.cx, "project", "init", project, "--repo", app)
	}
	check()
	_, diag := cliStreams(t, 2, nil, f.cx, "run", "local", app, "ambiguous", "--cmd", "--", "true")
	if !strings.Contains(diag, "repository belongs to multiple projects") || !strings.Contains(diag, "use --project") ||
		!strings.Contains(diag, "(p, q)") || !strings.Contains(diag, "cx project prune") {
		t.Fatal(diag)
	}
}

func TestSubmissionReportsProjectSource(t *testing.T) {
	f := newControllerFixture(t)
	t.Setenv("CX_PROJECT", "")
	src := filepath.Join(t.TempDir(), "checkout-name")
	snapWriteTest(t, filepath.Join(src, "fixture"), "snapshot")
	cliOutput(t, 0, nil, "git", "-C", src, "init", "-q")
	cliOutput(t, 0, nil, "git", "-C", src, "add", "--all")
	cliOutput(t, 0, nil, "git", "-C", src, "-c", "user.name=fixture", "-c", "user.email=fixture@invalid", "commit", "-qm", "base")
	cliOutput(t, 0, nil, f.cx, "project", "init", "assigned", "--repo", src)
	out, diag := cliStreams(t, 0, nil, f.cx, "run", "local", src, "text", "--sync", "--cmd", "--", "true")
	if string(out) != "assigned/text\n" || !strings.Contains(diag, "project assigned (from project definition containing ") {
		t.Fatalf("run output: %s (%s)", out, diag)
	}
	out = cliOutput(t, 0, nil, f.cx, "submit", "local", src, "json", "--json", "--sync", "--cmd", "--", "true")
	var report struct {
		Project string `json:"project"`
		Source  string `json:"project_source"`
	}
	if err := json.Unmarshal(out, &report); err != nil || report.Project != "assigned" || report.Source != "project definition containing "+canonicalPath(src) {
		t.Fatalf("submit output: %s (%v)", out, err)
	}
	// A multi-repository project that also contains src does not displace its single-repository project.
	other := filepath.Join(t.TempDir(), "other")
	snapWriteTest(t, filepath.Join(other, "fixture"), "other")
	cliOutput(t, 0, nil, "git", "-C", other, "init", "-q")
	cliOutput(t, 0, nil, "git", "-C", other, "add", "--all")
	cliOutput(t, 0, nil, "git", "-C", other, "-c", "user.name=fixture", "-c", "user.email=fixture@invalid", "commit", "-qm", "base")
	cliOutput(t, 0, nil, f.cx, "project", "init", "combined", "--repo", src, "--repo", other)
	out, diag = cliStreams(t, 0, nil, f.cx, "run", "local", src, "solo", "--sync", "--cmd", "--", "true")
	if string(out) != "assigned/solo\n" || !strings.Contains(diag, "single-repository project for ") {
		t.Fatalf("run with a single-repository project: %s (%s)", out, diag)
	}
}
