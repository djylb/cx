package main

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/djylb/timeshim"
)

func TestB3ControllerContract(t *testing.T) {
	f := newControllerFixture(t)
	repo := filepath.Join(f.home, "repo")
	cliOutput(t, 0, nil, "git", "init", "--quiet", repo)
	invoke := func(code int, args ...string) []byte {
		return cliOutput(t, code, nil, f.cx, args...)
	}
	if got := invoke(0, "project", "init", "demo", "--default-host", "local", "--repo", repo, repo); string(got) != "demo\n" {
		t.Fatal(string(got))
	}
	invoke(2, "project", "init", "demo", "--repo", repo)
	for _, action := range []string{"ls", "list"} {
		if got := invoke(0, "project", action); string(got) != "demo\n" {
			t.Fatal(string(got))
		}
	}
	invoke(2, "project", "list", "unexpected")
	var def fields
	if err := json.Unmarshal(invoke(0, "project", "show", "demo"), &def); err != nil || def["default_host"] != "local" {
		t.Fatalf("project definition: %v (%v)", def, err)
	}
	script := filepath.Join(f.home, "long script")
	if e := os.WriteFile(script, append(append([]byte("#"), bytes.Repeat([]byte("x"), 12000)...), []byte("\nprintf '%s\\n' 'literal $HOME'\nexit 17\n")...), 0600); e != nil {
		t.Fatal(e)
	}
	if got := cliOutput(t, 17, nil, f.cx, "exec", "local", "--tag", "script", "--wait", "--script", script, "--shell", "sh"); string(got) != "literal $HOME\n" {
		t.Fatal(string(got))
	}
	for _, tc := range []struct{ op, want string }{
		{"requests", "[]"}, {"plan", `{"event":null,"observed":false}`},
		{"diff", `{"event":null,"observed":false}`}, {"events", ""}, {"outbox", ""},
	} {
		if got := cliOutput(t, 0, nil, f.cx, tc.op, "local:p/script"); string(bytes.TrimSpace(got)) != tc.want {
			t.Fatalf("%s: %q", tc.op, got)
		}
	}
}

func TestB3SnapshotResult(t *testing.T) {
	f := newControllerFixture(t)
	src := filepath.Join(f.home, "input")
	if e := os.Mkdir(src, 0700); e != nil {
		t.Fatal(e)
	}
	if e := os.WriteFile(filepath.Join(src, "original"), []byte("base\n"), 0600); e != nil {
		t.Fatal(e)
	}
	cliOutput(t, 0, nil, f.cx, "run", "local", src, "roundtrip", "--cmd", "--", "sh", "-c", "echo changed > original && mkdir artifacts && echo asset > artifacts/test && echo report")
	cliOutput(t, 0, nil, f.cx, "wait", "p/roundtrip", "--timeout", "2m")
	// Wait collects the result, so a plain result reads the cache.
	cliOutput(t, 0, nil, f.cx, "result", "p/roundtrip")
	if got := cliOutput(t, 0, nil, f.cx, "result", "p/roundtrip", "--wait"); !bytes.Contains(got, []byte("artifacts/test (6 bytes)")) {
		t.Fatal(string(got))
	}
	if got := cliOutput(t, 0, nil, f.cx, "patch", "p/roundtrip", "--repo", "input", "--full"); !bytes.Contains(got, []byte("+changed\n")) {
		t.Fatal(string(got))
	}
}

func TestProjectSnapshotCLI(t *testing.T) {
	f := newControllerFixture(t)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(f.home, "config"))
	t.Setenv("CX_SNAPSHOT_STORE", filepath.Join(f.home, "snapshots"))
	t.Setenv("CX_DEFAULT_HOST", "local")
	t.Setenv("GOWORK", "off")
	src, dep := filepath.Join(f.home, "worker"), filepath.Join(f.home, "dependency")
	snapWriteTest(t, filepath.Join(dep, ".gitattributes"), "*.cmd text eol=crlf\n")
	snapWriteTest(t, filepath.Join(dep, "wrapper.cmd"), "base\r\n")
	for _, repo := range []string{src, dep} {
		snapWriteTest(t, filepath.Join(repo, "content"), "base\n")
		snapWriteTest(t, filepath.Join(repo, ".gitignore"), ".cargo/\n")
		snapWriteTest(t, filepath.Join(repo, "subdir", "content"), "subdir\n")
		cliOutput(t, 0, nil, "git", "-C", repo, "init", "--quiet")
		cliOutput(t, 0, nil, "git", "-C", repo, "add", ".")
		cliOutput(t, 0, nil, "git", "-C", repo, "-c", "user.name=fixture", "-c", "user.email=fixture@invalid", "commit", "-qm", "baseline")
	}
	snapWriteTest(t, filepath.Join(src, ".cargo", "config.toml"), "explicit\n")
	snapWriteTest(t, filepath.Join(src, ".cargo", "omitted"), "ignored\n")
	snapWriteTest(t, filepath.Join(dep, "input.local"), "local\n")
	cliOutput(t, 0, nil, f.cx, "project", "init", "demo", "--repo", dep, src,
		"--include", "worker:.cargo/*.toml", "--include", src+":.cargo/config.toml", "--include", "dependency:input.local")
	show := cliOutput(t, 0, nil, f.cx, "project", "show", "demo")
	for _, pattern := range []string{".cargo/*.toml", ".cargo/config.toml", "input.local"} {
		if !bytes.Contains(show, []byte(`"`+pattern+`"`)) {
			t.Fatalf("project show omitted %q: %s", pattern, show)
		}
	}
	// A linked worktree is a member in its own right: its path and branch are kept and
	// --include can name it.
	linked := filepath.Join(f.home, "dependency-linked")
	cliOutput(t, 0, nil, "git", "-C", dep, "worktree", "add", "-q", "-b", "linked", linked)
	snapWriteTest(t, filepath.Join(linked, "input.local"), "linked\n")
	cliOutput(t, 0, nil, f.cx, "project", "init", "linked", "--repo", linked, "--include", "dependency-linked:input.local")
	var linkedDef struct {
		Repositories []struct {
			Path    string
			Branch  string `json:"integration_branch"`
			Include []string
		}
	}
	if err := json.Unmarshal(cliOutput(t, 0, nil, f.cx, "project", "show", "linked"), &linkedDef); err != nil {
		t.Fatal(err)
	}
	physical, _ := filepath.EvalSymlinks(linked)
	if len(linkedDef.Repositories) != 1 || linkedDef.Repositories[0].Path != physical ||
		linkedDef.Repositories[0].Branch != "linked" || !slices.Equal(linkedDef.Repositories[0].Include, []string{"input.local"}) {
		t.Fatalf("linked worktree member: %+v", linkedDef.Repositories)
	}
	if _, diag := cliStreams(t, 0, nil, f.cx, "snapshot", src, "--project", "undefined"); !strings.Contains(diag, "project undefined has no definition") {
		t.Fatalf("undefined project notice missing: %s", diag)
	}
	input := filepath.Join(src, "subdir")
	freeze := func(args ...string) SnapshotID {
		t.Helper()
		return SnapshotID(strings.TrimSpace(string(cliOutput(t, 0, nil, f.cx, append([]string{"snapshot", input}, args...)...))))
	}
	explicit := freeze("--project", "demo")
	t.Setenv("CX_PROJECT", "")
	if discovered := freeze(); discovered != explicit {
		t.Fatalf("different snapshot IDs for explicit and inferred project: %s vs %s", explicit, discovered)
	}
	m, e := loadSnapshot(explicit)
	if e != nil {
		t.Fatal(e)
	}
	if m.Main != "worker" || len(m.Repositories) != 2 || m.Repositories[0].Path != "dependency" || m.Repositories[1].Path != "worker" ||
		!reflect.DeepEqual(m.Repositories[1].Include, []string{".cargo/config.toml"}) {
		t.Fatalf("unexpected project snapshot: %+v", m)
	}
	if status := cliOutput(t, 0, nil, "git", "-C", dep, "status", "--porcelain", "--", "wrapper.cmd"); len(status) != 0 {
		t.Fatalf("CRLF fixture is dirty: %s", status)
	}
	depRepo := m.Repositories[0]
	bare := depRepo.bare(os.Getenv("CX_SNAPSHOT_STORE"))
	for oid, want := range map[string]string{depRepo.Base: "base\n", depRepo.OID: "base\r\n"} {
		if got := string(cliOutput(t, 0, nil, "git", "-C", bare, "cat-file", "blob", oid+":wrapper.cmd")); got != want {
			t.Fatalf("wrapper.cmd = %q, want %q", got, want)
		}
	}
	snapWriteTest(t, filepath.Join(dep, "wrapper.cmd"), "changed\r\n")
	modified := freeze("--project", "demo")
	checkRejected := func(id SnapshotID, reason string) {
		t.Helper()
		_, msg := cliStreams(t, 2, nil, f.cx, "run", "local", input, "reject", "--project", "demo", "--clean-base", "--snapshot", string(id), "--cmd", "--", "git", "--version")
		if !strings.Contains(msg, reason) || !strings.Contains(msg, "wrapper.cmd") || !strings.Contains(msg, "dependency") {
			t.Fatalf("expected path and %s diagnostic: %s", reason, msg)
		}
	}
	checkRejected(explicit, "Git status")
	cliOutput(t, 0, nil, "git", "-C", dep, "restore", "--", "wrapper.cmd")
	checkRejected(modified, "frozen snapshot")
	cliOutput(t, 0, nil, f.cx, "project", "init", "other", "--repo", dep)
	single, e := loadSnapshot(freeze("--project", "other"))
	if e != nil || single.Main != "worker/subdir" || len(single.Repositories) != 1 || len(single.Repositories[0].Include) != 0 {
		t.Fatalf("unexpected standalone snapshot: %+v (%v)", single, e)
	}
	const command = `set -eu
test "$(cat content)" = base
test "$(cat ../dependency/content)" = base
test "$(cat .cargo/config.toml)" = explicit
test -f ../dependency/input.local
test ! -e .cargo/omitted
echo edited > .cargo/config.toml
rm ../dependency/input.local
echo worker-edit > content
echo dependency-edit > ../dependency/content`
	cliOutput(t, 0, nil, f.cx, "run", "local", input, "roundtrip", "--project", "demo", "--clean-base", "--cmd", "--timeout", "10s", "--", "sh", "-c", command)
	const job = "demo/roundtrip"
	cliOutput(t, 0, nil, f.cx, "wait", job, "--timeout", "20s")
	for _, repo := range []string{"worker", "dependency"} {
		patch := cliOutput(t, 0, nil, f.cx, "patch", job, "--repo", repo, "--full")
		if !bytes.Contains(patch, []byte("+"+repo+"-edit\n")) || bytes.Contains(patch, []byte(".cargo/")) || bytes.Contains(patch, []byte("input.local")) {
			t.Fatalf("unexpected %s patch: %s", repo, patch)
		}
	}
	assertFile := func(path, want string) {
		t.Helper()
		if b, e := os.ReadFile(path); e != nil || string(b) != want {
			t.Fatalf("%s = %q (%v), want %q", path, b, e, want)
		}
	}
	for _, args := range [][]string{
		{"patch", job, "--full", "--repo", src},
		{"apply", job, src, "--repo", src},
		{"apply", job, src},
	} {
		_, diagnostic := cliStreams(t, 2, nil, f.cx, args...)
		if !strings.Contains(diagnostic, "--repo") || !strings.Contains(diagnostic, `"worker"`) || !strings.Contains(diagnostic, `"dependency"`) {
			t.Fatalf("missing snapshot paths for %v: %s", args, diagnostic)
		}
	}
	if _, diag := cliStreams(t, 2, nil, f.cx, "apply", job, "--keep-path", "content"); !strings.Contains(diag, "single changed repository") {
		t.Fatal(diag)
	}
	if _, diag := cliStreams(t, 1, nil, f.cx, "apply", job, "--repo", "worker", "--keep-path", ".cargo/config.toml"); !strings.Contains(diag, "not a changed file") {
		t.Fatal(diag)
	}
	assertFile(filepath.Join(src, "content"), "base\n")
	assertFile(filepath.Join(dep, "content"), "base\n")
	cliOutput(t, 0, nil, f.cx, "apply", job, "--repo", "dependency")
	assertFile(filepath.Join(src, "content"), "base\n")
	assertFile(filepath.Join(dep, "content"), "dependency-edit\n")
	cliOutput(t, 0, nil, f.cx, "apply", job, "--repo", "worker")
	assertFile(filepath.Join(src, "content"), "worker-edit\n")
	for _, repo := range []string{src, dep} {
		cliOutput(t, 0, nil, "git", "-C", repo, "restore", "--source=HEAD", "--staged", "--worktree", "--", "content")
	}
	cliOutput(t, 0, nil, f.cx, "apply", job, "--since-turn", "1")
	assertFile(filepath.Join(src, "content"), "worker-edit\n")
	assertFile(filepath.Join(dep, "content"), "dependency-edit\n")
	assertFile(filepath.Join(src, ".cargo", "config.toml"), "explicit\n")
	assertFile(filepath.Join(dep, "input.local"), "local\n")
	// The source path may belong to a retired worktree. Applying to an
	// explicitly named target only needs the sealed snapshot and that target.
	if err := os.Rename(input, input+"-moved"); err != nil {
		t.Fatal(err)
	}
	cliOutput(t, 0, nil, f.cx, "apply", job, linked, "--repo", "dependency", "--turn", "1")
	assertFile(filepath.Join(linked, "content"), "dependency-edit\n")
	if err := os.Rename(input+"-moved", input); err != nil {
		t.Fatal(err)
	}
	cliOutput(t, 0, nil, f.cx, "close", job)
	cliOutput(t, 0, nil, f.cx, "clean", job)

	cliOutput(t, 0, nil, f.cx, "project", "init", "missing", "--repo", src, dep,
		"--include", "worker:.cargo/missing.toml", "--include", "worker:.cargo/omitted/*",
		"--include", "dependency:missing-*.local")
	_, diag := cliStreams(t, 2, nil, f.cx, "snapshot", input, "--project", "missing")
	for _, pattern := range []string{".cargo/missing.toml", ".cargo/omitted/*", "missing-*.local"} {
		if !strings.Contains(diag, pattern) {
			t.Fatalf("missing include diagnostic omitted %q: %s", pattern, diag)
		}
	}
	prompt, batch := filepath.Join(f.home, "prompt"), filepath.Join(f.home, "batch")
	snapWriteTest(t, prompt, "fixture")
	snapWriteTest(t, batch, "other/first\t"+prompt+"\nmissing/second\t"+prompt+"\n")
	_, diag = cliStreams(t, 2, nil, f.cx, "run", "local", input, "--batch", batch)
	if !strings.Contains(diag, "missing-*.local") {
		t.Fatalf("batch did not check the second project's includes: %s", diag)
	}
	cliOutput(t, 11, nil, f.cx, "node", "status", "--job", "other/first")
}

func TestB3CenterBuildAndTaskResume(t *testing.T) {
	f := newControllerFixture(t)
	module := filepath.Join(f.home, "module")
	if e := os.MkdirAll(filepath.Join(module, "cmd", "cx"), 0700); e != nil {
		t.Fatal(e)
	}
	for n, s := range map[string]string{"go.mod": "module " + modulePath + "\n\ngo 1.23\n", "go.sum": "", "cmd/cx/ctl_deploy.go": "package main\nimport _ \"embed\"\n//go:embed message.txt\nvar message string\nfunc main(){print(message)}\n", "cmd/cx/message.txt": "fixture"} {
		if e := os.WriteFile(filepath.Join(module, n), []byte(s), 0600); e != nil {
			t.Fatal(e)
		}
	}
	t.Setenv("CX_MODULE", module)
	// The fixture watchdog also covers the cold compiler cache.
	ctx, cancel := fixtureContext(t)
	defer cancel()
	id, m, e := freezeCompilerSource(ctx)
	if e != nil {
		t.Fatal(e)
	}
	if len(m.Repositories) != 1 {
		t.Fatal(m)
	}
	binary, e := compileSnapshot(ctx, string(id), runtime.GOOS+"/"+runtime.GOARCH)
	if e != nil {
		t.Fatal(e)
	}
	if st, statErr := os.Stat(binary); statErr != nil || st.Size() == 0 {
		t.Fatal(statErr)
	}
	first, e := os.Stat(binary)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = compileSnapshot(ctx, string(id), runtime.GOOS+"/"+runtime.GOARCH); e != nil {
		t.Fatal(e)
	}
	again, e := os.Stat(binary)
	if e != nil || !os.SameFile(first, again) {
		t.Fatal("cache miss", e)
	}
	req := jobSubmission{ID: "p/packet", Host: "local", Source: module, Prompt: "abc"}
	raw, e := json.Marshal(req)
	if e != nil {
		t.Fatal(e)
	}
	var compressed bytes.Buffer
	z := gzip.NewWriter(&compressed)
	if _, err := z.Write(raw[:15]); err != nil {
		t.Fatal(err)
	}
	if err := z.Close(); err != nil {
		t.Fatal(err)
	}
	args := []string{"node", "task-receive", req.ID, snapSum(raw), strconv.Itoa(len(raw)), "2s"}
	cliOutput(t, 1, compressed.Bytes(), f.cx, args...)
	compressed.Reset()
	z.Reset(&compressed)
	if _, err := z.Write(raw[15:]); err != nil {
		t.Fatal(err)
	}
	if err := z.Close(); err != nil {
		t.Fatal(err)
	}
	out := cliOutput(t, 0, compressed.Bytes(), f.cx, args...)
	if !bytes.HasPrefix(out, []byte("15\n")) {
		t.Fatal(string(out))
	}
	if got := cliOutput(t, 0, nil, f.cx, args...); string(got) != "done\n" {
		t.Fatal(string(got))
	}
}

func TestB3AllRepositoryPreflight(t *testing.T) {
	f := newControllerFixture(t)
	t.Setenv("GIT_AUTHOR_NAME", "fixture")
	t.Setenv("GIT_COMMITTER_NAME", "fixture")
	t.Setenv("GIT_AUTHOR_EMAIL", "fixture@example.invalid")
	t.Setenv("GIT_COMMITTER_EMAIL", "fixture@example.invalid")
	root := filepath.Join(f.home, "module-set")
	src := filepath.Join(root, "first")
	other := filepath.Join(root, "second")
	for _, repo := range []string{src, other} {
		cliOutput(t, 0, nil, "git", "init", "--quiet", repo)
		for k, v := range map[string]string{"a": "base\n", "go.mod": "module " + filepath.Base(repo) + "\n\ngo 1.23\n"} {
			if e := os.WriteFile(filepath.Join(repo, k), []byte(v), 0600); e != nil {
				t.Fatal(e)
			}
		}
		cliOutput(t, 0, nil, "git", "-C", repo, "add", ".")
		cliOutput(t, 0, nil, "git", "-C", repo, "commit", "-qm", "fixture")
	}
	ctx, cancel := fixtureContext(t)
	defer cancel()
	t.Setenv("GOWORK", "off")
	t.Setenv("CX_SNAPSHOT_STORE", t.TempDir())
	snapshot, manifest, err := Freeze(ctx, src, FreezeOptions{Repositories: []projectRepository{{Path: src}, {Path: other}}})
	if err != nil {
		t.Fatal(err)
	}
	checkout := t.TempDir()
	if _, err = Materialize(ctx, checkout, manifest, ""); err != nil {
		t.Fatal(err)
	}
	for _, repo := range manifest.Repositories {
		if err = os.WriteFile(filepath.Join(checkout, "work", "tree", repo.Path, "a"), []byte("worker\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	const id, runID = "p/merge", "fixture-run"
	seal := func(turn int64, turnID string) {
		t.Helper()
		result, collectErr := Collect(ctx, checkout)
		if collectErr != nil {
			t.Fatal(collectErr)
		}
		dest, destErr := resultDest("local", id, runID, strconv.FormatInt(turn, 10))
		if destErr != nil {
			t.Fatal(destErr)
		}
		if destErr = os.MkdirAll(dest, 0700); destErr != nil {
			t.Fatal(destErr)
		}
		m := turnResult{Turn: turn, TurnID: turnID}
		for _, repo := range result.Repositories {
			if destErr = copyFile(filepath.Join(result.Dir, repo.Patch), filepath.Join(dest, repo.Patch)); destErr != nil {
				t.Fatal(destErr)
			}
			m.Repositories = append(m.Repositories, turnPatch{SnapshotPatch: repo})
		}
		if destErr = writeJSON(filepath.Join(dest, "result.json"), m); destErr != nil {
			t.Fatal(destErr)
		}
		if destErr = writeFixtureStatus(filepath.Join(f.home, "state", id), status{
			Project: "p", Job: "merge", RunID: runID, State: "done", Session: "fixture",
			Finished: turn, LastCompleted: turnID, CompletedStatus: "completed",
		}); destErr != nil {
			t.Fatal(destErr)
		}
	}
	seal(1, "fixture-turn-1")
	origin, err := originFile("local", id, runID)
	if err != nil {
		t.Fatal(err)
	}
	if err = writeJSON(origin, submissionOrigin{Source: src, Snapshot: snapshot}); err != nil {
		t.Fatal(err)
	}
	if e := os.WriteFile(filepath.Join(other, "a"), []byte("local\n"), 0600); e != nil {
		t.Fatal(e)
	}
	index := filepath.Join(src, ".git", "index")
	before, e := os.ReadFile(index)
	if e != nil {
		t.Fatal(e)
	}
	otherIndex := filepath.Join(other, ".git", "index")
	otherBefore, err := os.ReadFile(otherIndex)
	if err != nil {
		t.Fatal(err)
	}
	patch := cliOutput(t, 0, nil, f.cx, "patch", "p/merge", "--full")
	for _, repo := range []string{"first", "second"} {
		if !bytes.Contains(patch, []byte("# repo: "+repo+"\n")) {
			t.Fatalf("missing %s patch: %s", repo, patch)
		}
	}
	for _, args := range [][]string{nil, {"--allow-conflicts"}} {
		_, diag := cliStreams(t, 1, nil, f.cx, append([]string{"apply", "p/merge"}, args...)...)
		if !strings.Contains(diag, "second/a") {
			t.Fatalf("missing conflicting repository: %s", diag)
		}
	}
	second, err := os.ReadFile(filepath.Join(other, "a"))
	if err != nil || string(second) != "local\n" {
		t.Fatalf("preflight changed second worktree: %q (%v)", second, err)
	}
	b, e := os.ReadFile(filepath.Join(src, "a"))
	if e != nil || string(b) != "base\n" {
		t.Fatal(string(b), e)
	}
	after, e := os.ReadFile(index)
	if e != nil || !bytes.Equal(before, after) {
		t.Fatal("preflight changed first index", e)
	}
	otherAfter, err := os.ReadFile(otherIndex)
	if err != nil || !bytes.Equal(otherBefore, otherAfter) {
		t.Fatal("preflight changed second index", err)
	}
	if _, err = os.Stat(filepath.Join(f.home, "out", "p", "apply-log.jsonl")); !os.IsNotExist(err) {
		t.Fatalf("conflicting apply wrote a log: %v", err)
	}
	cliOutput(t, 0, nil, f.cx, "apply", "p/merge", "--repo", "first")
	second, err = os.ReadFile(filepath.Join(other, "a"))
	if err != nil || string(second) != "local\n" {
		t.Fatalf("single repository apply changed second worktree: %q (%v)", second, err)
	}
	cliOutput(t, 0, nil, "git", "-C", src, "commit", "-qm", "applied first turn")
	if e = os.WriteFile(filepath.Join(checkout, "work", "tree", "first", "a"), []byte("next\n"), 0600); e != nil {
		t.Fatal(e)
	}
	seal(2, "fixture-turn-2")
	patch = cliOutput(t, 0, nil, f.cx, "patch", id, "--full")
	for _, want := range []string{"# repo: first\n# since turn 2\n", "-worker\n+next\n", "# repo: second\n# since turn 1\n", "-base\n+worker\n"} {
		if !bytes.Contains(patch, []byte(want)) {
			t.Fatalf("mixed patch is missing %q: %s", want, patch)
		}
	}
	if e = os.WriteFile(filepath.Join(other, "a"), []byte("base\n"), 0600); e != nil {
		t.Fatal(e)
	}
	cliOutput(t, 0, nil, f.cx, "apply", "p/merge")
	for repo, want := range map[string]string{src: "next\n", other: "worker\n"} {
		if b, e = os.ReadFile(filepath.Join(repo, "a")); e != nil || string(b) != want {
			t.Fatal(string(b), e)
		}
	}
	log, e := os.ReadFile(filepath.Join(f.home, "out", "p", "apply-log.jsonl"))
	if e != nil || bytes.Count(log, []byte("\n")) != 3 {
		t.Fatal(string(log), e)
	}
}

func TestB3InteractiveContinuation(t *testing.T) {
	f := newControllerFixture(t)
	_, src, _ := runnerFixture(t)
	t.Setenv("FIXMODE", "question")
	ctxDir := filepath.Join(f.home, "context")
	if e := os.Mkdir(ctxDir, 0700); e != nil {
		t.Fatal(e)
	}
	if e := os.WriteFile(filepath.Join(ctxDir, "interactive.md"), []byte("Workflow"), 0600); e != nil {
		t.Fatal(e)
	}
	t.Setenv("CX_CONTEXT_DIR", ctxDir)
	t.Setenv("FIXPROMPT", "Workflow\nProject context is available in $CX_CONTEXT.\n"+jobToolsNote+strings.TrimRight(sandboxNote, "\n")+"\n\ntask")
	out := cliOutput(t, 6, nil, f.cx, "agent", "--host", "local", "--dir", src, "--inplace", "--interactive", "--tag", "conversation", "--idle-exit", "2m", "task")
	defer cliOutput(t, 0, nil, f.cx, "close", "local:p/conversation")
	if !bytes.Contains(out, []byte("STATUS: QUESTION")) || !bytes.Contains(out, []byte("JOB=p/conversation STATUS=QUESTION")) {
		t.Fatal(string(out))
	}
	out = cliOutput(t, 0, nil, f.cx, "agent", "--continue", "local:p/conversation", "second round")
	if !bytes.Contains(out, []byte("STATUS: DONE")) {
		t.Fatal(string(out))
	}
	past := cliOutput(t, 0, nil, f.cx, "result", "local:p/conversation", "--turn", "1", "--wait")
	if !bytes.Contains(past, []byte("Next?")) {
		t.Fatal(string(past))
	}
}
func TestB3ChatContract(t *testing.T) {
	f := newControllerFixture(t)
	t.Setenv("CX_CHAT_LOCAL_ROOT", filepath.Join(f.home, "chat"))
	row := cliOutput(t, 0, nil, f.cx, "chat", "post", "reports", "say @member")
	data := cliOutput(t, 0, nil, f.cx, "chat", "read", "reports")
	var posted, read fields
	if json.Unmarshal(row, &posted) != nil || json.Unmarshal(data, &read) != nil || posted["text"] != "say @member" || !reflect.DeepEqual(posted, read) {
		t.Fatalf("chat post %s / read %s", row, data)
	}
	cliOutput(t, 0, nil, f.cx, "chat", "wait", "reports", "--mention", "member", "--timeout", "2m")
	if data := cliOutput(t, 0, nil, f.cx, "chat", "read", "reports", "--cursor", "default"); len(data) > 0 {
		t.Fatal(string(data))
	}
	checkWait := func(want int, limit, event string) {
		t.Helper()
		out := cliOutput(t, want, nil, f.cx, "wait", "--any", "--chat", "reports", "--timeout", limit, "--all-sessions", "--from-start")
		if want == 124 {
			if len(out) != 0 {
				t.Fatalf("unexpected wait output: %s", out)
			}
			return
		}
		var result fields
		if err := json.Unmarshal(out, &result); err != nil {
			t.Fatalf("wait output %q: %v", out, err)
		}
		if id, ok := result["event_id"].(string); !ok || id == "" || result["event"] != event {
			t.Fatalf("expected %s event with identity: %s", event, out)
		}
	}
	checkWait(0, "2m", "chat")
	cliOutput(t, 17, nil, f.cx, "exec", "local", "--tag", "failed", "--wait", "--", "sh", "-c", "exit 17")
	checkWait(1, "2m", "terminal")
	checkWait(124, "300ms", "")
	cliOutput(t, 0, nil, f.cx, "chat", "post", "reports", "--type", "decision", "ship")
	if runtime.GOOS == "darwin" {
		d, e := os.ReadFile(filepath.Join(f.home, "out", "p", "decisions.jsonl"))
		if e != nil || !bytes.Contains(d, []byte("ship")) {
			t.Fatal(string(d), e)
		}
	}
	// One failed observer and one idle observer keep waiting until the deadline.
	brokenRoot := filepath.Join(f.home, "broken")
	if err := os.MkdirAll(filepath.Join(brokenRoot, "p-meta.git"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CX_CHAT_LOCAL_ROOT", brokenRoot)
	// The limit leaves a loaded host time to start the node and see it fail.
	if out, diag := cliStreams(t, 124, nil, f.cx, "wait", "--any", "--all-sessions", "--chat", "reports", "--timeout", "5s"); len(out) != 0 ||
		!strings.Contains(diag, "#reports unavailable, retrying") {
		t.Fatalf("failed channel wait: %s (%s)", out, diag)
	}
}

func TestB3LinuxCenterSetup(t *testing.T) {
	f := newControllerFixture(t)
	root := filepath.Join(f.home, "center")
	if e := os.Mkdir(root, 0700); e != nil {
		t.Fatal(e)
	}
	target := filepath.Join(root, "cx")
	if e := os.Symlink(f.cx, target); e != nil {
		t.Fatal(e)
	}
	module := filepath.Join(f.home, "src")
	if e := os.MkdirAll(filepath.Join(module, "cmd", "cx"), 0700); e != nil {
		t.Fatal(e)
	}
	for n, s := range map[string]string{"go.mod": "module " + modulePath + "\n\ngo 1.23\n", "go.sum": "", "cmd/cx/ctl_deploy.go": "package main\nimport \"fmt\"\nfunc main(){fmt.Println(\"built on center\")}\n"} {
		if e := os.WriteFile(filepath.Join(module, n), []byte(s), 0600); e != nil {
			t.Fatal(e)
		}
	}
	t.Setenv("CX_MODULE", module)
	t.Setenv("CX_SETUP_BINARY", "")
	mockCenterSSH(t, f.home, root)
	ctx, cancel := fixtureContext(t)
	defer cancel()
	handled, e := deployFromCenter(ctx, endpoint{SSH: "center", CX: target, Platform: "linux/amd64"}, runtime.GOOS+"/"+runtime.GOARCH)
	if e != nil || !handled {
		t.Fatal(handled, e)
	}
	if got := cliOutput(t, 0, nil, target); string(got) != "built on center\n" {
		t.Fatal(string(got))
	}
}

// mockCenterSSH runs commands for a center locally, with root as its home.
func mockCenterSSH(t *testing.T, bin, root string) {
	t.Helper()
	t.Setenv("CX_TEST_CENTER", root)
	mock := `#!/bin/sh
set -eu
while test "$1" != --; do shift; done
shift 2
cd "$CX_TEST_CENTER"
export HOME="$PWD" CXRUN_STATE="$PWD/state"
exec /bin/sh -c "$1"
`
	if e := os.WriteFile(filepath.Join(bin, "ssh"), []byte(mock), 0700); e != nil {
		t.Fatal(e)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
}

// A center without a node, or with one that cannot build the current source
// layout, gets its node from the source's own build command.
func TestB3LinuxCenterReplacesNode(t *testing.T) {
	const source = `package main

import (
	"crypto/sha256"
	"fmt"
	"os"
)

func main() {
	if len(os.Args) < 3 {
		fmt.Println("replaced")
		return
	}
	switch os.Args[2] {
	case "version":
		exe, _ := os.Executable()
		b, _ := os.ReadFile(exe)
		fmt.Printf("%x\n", sha256.Sum256(b))
	case "install":
		b, _ := os.ReadFile(os.Args[3])
		_ = os.Remove(os.Args[4])
		if err := os.WriteFile(os.Args[4], b, 0700); err != nil {
			panic(err)
		}
		fmt.Println("installed")
	}
}
`
	f := newControllerFixture(t)
	root := filepath.Join(f.home, "center")
	module := filepath.Join(f.home, "src")
	for _, dir := range []string{root, filepath.Join(module, "cmd", "cx")} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	for n, s := range map[string]string{"go.mod": "module " + modulePath + "\n\ngo 1.23\n", "go.sum": "", "cmd/cx/ctl_deploy.go": source} {
		if err := os.WriteFile(filepath.Join(module, n), []byte(s), 0600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("CX_MODULE", module)
	t.Setenv("CX_SETUP_BINARY", "")
	mockCenterSSH(t, f.home, root)
	ctx, cancel := fixtureContext(t)
	defer cancel()

	_, m, err := freezeCompilerSource(ctx)
	if err != nil {
		t.Fatal(err)
	}
	fresh := filepath.Join(root, "fresh")
	digest, err := bootstrapCompiler(ctx, endpoint{SSH: "center", CX: fresh, Platform: "linux/amd64"}, m)
	if err != nil {
		t.Fatal(err)
	}
	if want, hashErr := fileHash(fresh); hashErr != nil || digest != want {
		t.Fatalf("digest %s, installed %s (%v)", digest, want, hashErr)
	}

	old := filepath.Join(root, "cx")
	script := "#!/bin/sh\nif test \"$2\" = compiler-install; then echo 'no Go files' >&2; exit 1; fi\nexec " + shellQuote(f.cx) + " \"$@\"\n"
	if err = os.WriteFile(old, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	handled, err := deployFromCenter(ctx, endpoint{SSH: "center", CX: old, Platform: "linux/amd64"}, runtime.GOOS+"/"+runtime.GOARCH)
	if err != nil || !handled {
		t.Fatal(handled, err)
	}
	if got := cliOutput(t, 0, nil, old); string(got) != "replaced\n" {
		t.Fatal(string(got))
	}
}

func TestB3SubmissionShow(t *testing.T) {
	f := newControllerFixture(t)
	dir, e := submissionDir("local", "p/show")
	if e != nil {
		t.Fatal(e)
	}
	if e = os.MkdirAll(dir, 0700); e != nil {
		t.Fatal(e)
	}
	s := submissionProgress{State: "submitting", Project: "p", Job: "show", Phase: "packet", Bytes: 1024}
	if e = writeJSON(filepath.Join(dir, "submission.json"), s); e != nil {
		t.Fatal(e)
	}
	lock, e := lockPath(filepath.Join(dir, "worker.lock"), os.O_CREATE)
	if e != nil || lock == nil {
		t.Fatal(e)
	}
	show := func(want string) {
		t.Helper()
		var result submissionProgress
		if e := json.Unmarshal(cliOutput(t, 0, nil, f.cx, "show", "local:p/show", "--json"), &result); e != nil || result.State != want || result.Bytes != 1024 {
			t.Fatal(result, e)
		}
	}
	show("submitting")
	if err := lock.Close(); err != nil {
		t.Fatal(err)
	}
	show("submit_failed")
}

func TestB3ReuseCleanAndGate(t *testing.T) {
	f := newControllerFixture(t)
	dir := filepath.Join(f.home, "external")
	if e := os.MkdirAll(filepath.Join(dir, "scripts"), 0700); e != nil {
		t.Fatal(e)
	}
	a := []string{"exec", "local", "--cwd", dir, "--env", "CX_TEST_ENV=value", "--tag", "first", "--wait", "--", "sh", "-c", "echo \"$CX_TEST_ENV\"; exit 3"}
	if b := cliOutput(t, 3, nil, f.cx, a...); string(b) != "value\n" {
		t.Fatal(string(b))
	}
	a[7] = "second"
	a = append(a[:8], append([]string{"--reuse"}, a[8:]...)...)
	var hit reuseHit
	if e := json.Unmarshal(cliOutput(t, 3, nil, f.cx, a...), &hit); e != nil || !hit.Reused || hit.Job != "p/first" {
		t.Fatal(hit, e)
	}
	cliOutput(t, 0, nil, f.cx, "clean", "p/first")
	if _, e := os.Stat(dir); e != nil {
		t.Fatal(e)
	}
	gate := filepath.Join(dir, "scripts", "gate.sh")
	if e := os.WriteFile(gate, []byte("#!/bin/sh\nprintf '%s\\n' \"$1\"\nexit 17\n"), 0700); e != nil {
		t.Fatal(e)
	}
	t.Setenv("CX_TEST_COMMAND", gate)
	for _, args := range [][]string{{"gate", dir, "literal arg"}, {"test", "literal arg"}} {
		if out := cliOutput(t, 17, nil, f.cx, args...); string(out) != "literal arg\n" {
			t.Fatalf("%v: %q", args, out)
		}
	}
}

func TestB3DroppedSnapshotConnection(t *testing.T) {
	f := newControllerFixture(t)
	t.Setenv("CX_PUBLISH_RETRY_WINDOW", "0")
	root := filepath.Join(f.home, "src")
	if e := os.Mkdir(root, 0700); e != nil {
		t.Fatal(e)
	}
	if e := os.WriteFile(filepath.Join(root, "note"), []byte("data"), 0600); e != nil {
		t.Fatal(e)
	}
	ctx, cancel := fixtureContext(t)
	defer cancel()
	sid, _, e := Freeze(ctx, root, FreezeOptions{})
	if e != nil {
		t.Fatal(e)
	}
	remote := filepath.Join(f.home, "remote")
	if e = os.Mkdir(remote, 0700); e != nil {
		t.Fatal(e)
	}
	sh := filepath.Join(f.home, "ssh")
	t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
	if e = os.WriteFile(sh, []byte("#!/bin/sh\nexit 255\n"), 0700); e != nil {
		t.Fatal(e)
	}
	h := endpoint{SSH: "fixture", CX: f.cx, State: remote, Platform: runtime.GOOS + "/" + runtime.GOARCH}
	if e = Publish(ctx, h, sid, nil); e == nil {
		t.Fatal("missing transport error")
	}
	store, e := snapStore()
	if e != nil {
		t.Fatal(e)
	}
	matches, e := filepath.Glob(filepath.Join(store, "published", "*", string(sid)+".tar"))
	if e != nil || len(matches) != 1 {
		t.Fatal(matches, e)
	}
	if e = os.WriteFile(sh, []byte("#!/bin/sh\nwhile test \"$1\" != --; do shift; done\nshift 2\nexec /bin/sh -c \"$1\"\n"), 0700); e != nil {
		t.Fatal(e)
	}
	if e = Publish(ctx, h, sid, nil); e != nil {
		t.Fatal(e)
	}
	if _, e = os.Stat(matches[0]); !os.IsNotExist(e) {
		t.Fatal("staging archive retained after acknowledgement", e)
	}
}

func TestB3ResumeResultStream(t *testing.T) {
	f := newControllerFixture(t)
	cliOutput(t, 0, nil, f.cx, "exec", "local", "--tag", "download", "--wait", "--", "sh", "-c", "echo finished")
	dir, err := jobDir(os.Getenv("CXRUN_STATE"), "p/download")
	if err != nil {
		t.Fatal(err)
	}
	var s status
	if err = loadJobStatusInto(dir, &s); err != nil {
		t.Fatal(err)
	}
	ssh := filepath.Join(f.home, "ssh")
	t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
	// Forward the request locally. Drop the mock transport after 30 archive bytes.
	shim := "#!/bin/sh\nwhile test \"$1\" != --; do shift; done\nshift 2\n"
	drop := shim + "sh -c \"$1\" | { IFS= read -r size; printf '%s\\n' \"$size\"; dd bs=1 count=30 2>/dev/null; }\nexit 255\n"
	if err = os.WriteFile(ssh, []byte(drop), 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := fixtureContext(t)
	defer cancel()
	dest := filepath.Join(f.home, "received")
	h := endpoint{SSH: "fixture", CX: f.cx, State: os.Getenv("CXRUN_STATE"), Platform: runtime.GOOS + "/" + runtime.GOARCH}
	if err = fetchTurn(ctx, h, "p/download", s.RunID, "1", dest, true); !errors.Is(err, ctlExit(9)) {
		t.Fatal(err)
	}
	fi, err := os.Stat(dest + ".part")
	if err != nil || fi.Size() != 30 {
		t.Fatal(fi, err)
	}
	if err = os.WriteFile(ssh, []byte(shim+"exec sh -c \"$1\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	if err = fetchTurn(ctx, h, "p/download", s.RunID, "1", dest, true); err != nil {
		t.Fatal(err)
	}
	if report, err := os.ReadFile(filepath.Join(dest, "last.md")); err != nil || !bytes.Contains(report, []byte("finished")) {
		t.Fatal(string(report), err)
	}
	if log, err := os.ReadFile(filepath.Join(dest, "output.log")); err != nil || string(log) != "finished\n" {
		t.Fatal(string(log), err)
	}
}

func TestB3MirrorRef(t *testing.T) {
	f := newControllerFixture(t)
	dir := filepath.Join(f.home, "input")
	cliOutput(t, 0, nil, "git", "init", "-q", "-b", "topic", dir)
	t.Setenv("GIT_AUTHOR_NAME", "fixture")
	t.Setenv("GIT_AUTHOR_EMAIL", "fixture")
	t.Setenv("GIT_COMMITTER_NAME", "fixture")
	t.Setenv("GIT_COMMITTER_EMAIL", "fixture")
	cliOutput(t, 0, nil, "git", "-C", dir, "commit", "--allow-empty", "-qm", "base")
	id := strings.TrimSpace(string(cliOutput(t, 0, nil, f.cx, "mirror", dir)))
	m, e := loadSnapshot(SnapshotID(id))
	if e != nil {
		t.Fatal(e)
	}
	store, e := snapStore()
	if e != nil {
		t.Fatal(e)
	}
	r := m.Repositories[0]
	ref := strings.TrimSpace(string(cliOutput(t, 0, nil, "git", "-C", r.bare(store), "rev-parse", "refs/heads/topic")))
	if ref != *r.Head {
		t.Fatal(ref, r.Head)
	}
}

func TestB3EmbeddedPolicies(t *testing.T) {
	t.Setenv("CX_POLICY_DIR", t.TempDir())
	for _, name := range []string{"preamble.md", "interactive.md", "stall-nudge.md"} {
		got, e := controllerPolicy(name)
		if e != nil {
			t.Fatal(e)
		}
		if strings.TrimSpace(got) == "" {
			t.Fatalf("empty embedded policy %s", name)
		}
	}
}

func TestB3CenterWithoutGoUsesDelta(t *testing.T) {
	f := newControllerFixture(t)
	if _, e := exec.LookPath("rsync"); e != nil {
		t.Skip("rsync unavailable")
	}
	center := filepath.Join(f.home, "center")
	if e := os.Mkdir(center, 0700); e != nil {
		t.Fatal(e)
	}
	t.Setenv("CX_FIXTURE_CENTER", center)
	t.Setenv("CX_FIXTURE_CX", f.cx)
	t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("CX_PUBLISH_RETRY_WINDOW", "0")
	ssh := `#!/bin/sh
set -eu
cd "$CX_FIXTURE_CENTER"
while test "$1" != fixture; do shift; done
shift
case "$1" in
  "command -v go"*) exit 42 ;;
  rsync) cmp cx .cx-delta-*; exec "$@" ;;
  *) exec /bin/sh -c "$1" ;;
esac
`
	if e := os.WriteFile(filepath.Join(f.home, "ssh"), []byte(ssh), 0700); e != nil {
		t.Fatal(e)
	}
	target := filepath.Join(center, "cx")
	data := []byte("#!/bin/sh\nexec \"$CX_FIXTURE_CX\" \"$@\" #old\n")
	if e := os.WriteFile(target, data, 0700); e != nil {
		t.Fatal(e)
	}
	next := filepath.Join(f.home, "new-cx")
	data = bytes.Replace(data, []byte("#old"), []byte("#new"), 1)
	if e := os.WriteFile(next, data, 0700); e != nil {
		t.Fatal(e)
	}
	ctx, cancel := fixtureContext(t)
	defer cancel()
	h := endpoint{SSH: "fixture", CX: target, State: filepath.Join(center, "state"), Platform: "linux/amd64"}
	if handled, e := deployFromCenter(ctx, h, h.Platform); e != nil || handled {
		t.Fatal(handled, e)
	}
	if e := deltaInstall(ctx, h, next, snapSum(data)); e != nil {
		t.Fatal(e)
	}
	if got, e := os.ReadFile(target); e != nil || !bytes.Equal(data, got) {
		t.Fatal(string(got), e)
	}
}

func TestB3SessionScope(t *testing.T) {
	f := newControllerFixture(t)
	t.Setenv("CX_SESSION", "")
	t.Setenv("CODEX_THREAD_ID", "one")
	cliOutput(t, 0, nil, f.cx, "exec", "local", "--tag", "one", "--wait", "--", "true")
	t.Setenv("CLAUDE_CODE_SESSION_ID", "nested")
	t.Setenv("CLAUDE_CODE_HOST_SESSION_ID", "two")
	cliOutput(t, 0, nil, f.cx, "exec", "local", "--tag", "two", "--wait", "--", "true")
	for _, tc := range []struct {
		want map[string]string
		args []string
	}{
		{want: map[string]string{"two": "two"}},
		{args: []string{"--all"}, want: map[string]string{"one": "one", "two": "two"}},
		{args: []string{"--session", "one"}, want: map[string]string{"one": "one"}},
	} {
		args := append([]string{"ls", "--json"}, tc.args...)
		goOut := cliOutput(t, 0, nil, f.cx, args...)
		parse := func(b []byte) map[string]string {
			v := map[string]string{}
			for line := range bytes.SplitSeq(bytes.TrimSpace(b), []byte("\n")) {
				var row status
				if e := json.Unmarshal(line, &row); e != nil {
					t.Fatal(e)
				}
				v[row.Job] = row.Session
			}
			return v
		}
		got := parse(goOut)
		if !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("%v: Go %v, want %v", args, got, tc.want)
		}
	}
}

func TestB3RetryWindow(t *testing.T) {
	t.Setenv("CX_PUBLISH_RETRY_WINDOW", "6.5")
	ctx, cancel := fixtureContext(t)
	defer cancel()
	clock := timeshim.NewFake(time.Now())
	ctx = clockContext(ctx, clock)
	attempts := 0
	done := make(chan error, 1)
	go func() {
		done <- retryTransfer(ctx, func() error {
			attempts++
			return ctlExit(9)
		})
	}()
	if err := clock.WaitDeadline(ctx, clock.Now().Add(5*time.Second)); err != nil {
		t.Fatal(err)
	}
	clock.AdvanceToNext()
	if err := <-done; !errors.Is(err, ctlExit(9)) || attempts != 2 {
		t.Fatal(attempts, err)
	}
	attempts = 0
	invalid := errors.New("invalid manifest")
	err := retryTransfer(ctx, func() error { attempts++; return invalid })
	if !errors.Is(err, invalid) || attempts != 1 {
		t.Fatal(attempts, err)
	}
}

func TestB3FailedSubmissionReplacementAndClean(t *testing.T) {
	f := newControllerFixture(t)
	src := filepath.Join(f.home, "input")
	if err := os.Mkdir(src, 0700); err != nil {
		t.Fatal(err)
	}
	payload := filepath.Join(src, "payload")
	if err := os.WriteFile(payload, []byte("old"), 0600); err != nil {
		t.Fatal(err)
	}
	old := SnapshotID(strings.TrimSpace(string(cliOutput(t, 0, nil, f.cx, "snapshot", src))))
	seed := func(host, id string) string {
		t.Helper()
		dir, err := submissionDir(host, id)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
		q := queuedJob{Request: jobSubmission{Host: host, ID: id, Snapshot: old}}
		data, err := json.Marshal(q)
		if err != nil {
			t.Fatal(err)
		}
		if err = snapImmutable(filepath.Join(dir, "input.json"), data); err != nil {
			t.Fatal(err)
		}
		if err = writeJSON(filepath.Join(dir, "submission.json"), submissionProgress{State: "submit_failed", Reason: "fixture disconnect"}); err != nil {
			t.Fatal(err)
		}
		if err = rememberRoute(id, host); err != nil {
			t.Fatal(err)
		}
		return dir
	}

	t.Run("replace", func(t *testing.T) {
		dir := seed("local", "p/retry")
		if err := os.WriteFile(payload, []byte("new"), 0600); err != nil {
			t.Fatal(err)
		}
		args := []string{"local", src, "retry", "--cmd", "--sync", "--", "sh", "-c", "cat payload"}
		_, diag := cliStreams(t, 2, nil, f.cx, append([]string{"run"}, args...)...)
		if !strings.Contains(diag, "--force") {
			t.Errorf("missing retry guidance: %s", diag)
		}
		cliOutput(t, 0, nil, f.cx, append([]string{"run", "--force"}, args...)...)
		var q queuedJob
		if err := readJSON(filepath.Join(dir, "input.json"), &q); err != nil || q.Request.Snapshot == "" || q.Request.Snapshot == old {
			t.Fatalf("replacement snapshot = %q, old = %q, error = %v", q.Request.Snapshot, old, err)
		}
		cliOutput(t, 0, nil, f.cx, "wait", "local:p/retry", "--timeout", "10s")
	})

	t.Run("clean", func(t *testing.T) {
		dir := seed("offline", "p/failed")
		config := filepath.Join(f.home, ".config", "cx", "hosts.toml")
		if err := os.MkdirAll(filepath.Dir(config), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(config, []byte("[hosts.offline]\nssh = 'fixture'\n"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(f.home, "ssh"), []byte("#!/bin/sh\nexit 255\n"), 0700); err != nil {
			t.Fatal(err)
		}
		t.Setenv("PATH", f.home+string(os.PathListSeparator)+os.Getenv("PATH"))
		cliOutput(t, 0, nil, f.cx, "clean", "offline:p/failed")
		route, err := routePath("p/failed")
		if err != nil {
			t.Fatal(err)
		}
		for _, path := range []string{filepath.Join(dir, "input.json"), filepath.Join(dir, "submission.json"), route} {
			if _, statErr := os.Stat(path); !os.IsNotExist(statErr) {
				t.Errorf("failed record remains at %s: %v", path, statErr)
			}
		}
	})
}
