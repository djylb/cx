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

func TestProjectReadonlySnapshot(t *testing.T) {
	f := newControllerFixture(t)
	ctx := snapTestCtx(t)
	base := t.TempDir()
	app, input := filepath.Join(base, "app"), filepath.Join(base, "data")
	snapWriteTest(t, filepath.Join(app, "source.txt"), "source\n")
	snapWriteTest(t, filepath.Join(input, "fixture.txt"), "frozen input\n")
	cliOutput(t, 0, nil, "git", "-C", app, "init", "-q")
	cliOutput(t, 0, nil, "git", "-C", app, "add", "--all")
	cliOutput(t, 0, nil, "git", "-C", app, "-c", "user.name=fixture", "-c", "user.email=fixture@invalid", "commit", "-qm", "base")
	cliOutput(t, 0, nil, f.cx, "project", "init", "p", "--repo", app, "--context", input)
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
	next, _ := freeze()
	t.Setenv("CX_SNAPSHOT_STORE", nodeStore)
	baseline := jobBaseline{refreshRequest: refreshRequest{Snapshot: next}, Request: "refresh-fixture", FromTurn: 1}
	if _, err = refreshCheckout(ctx, job, baseline); err != nil {
		t.Fatal(err)
	}
	checkContents("refreshed input\n")

	snapWriteTest(t, filepath.Join(dst, "fixture.txt"), "local change\n")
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
