package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
)

func TestSnapshotJSONSelectedWorktrees(t *testing.T) {
	f := newControllerFixture(t)
	state, _, prompt := runnerFixture(t)
	t.Setenv("CX_POLICY_DIR", t.TempDir())
	snapWriteTest(t, filepath.Join(os.Getenv("CX_POLICY_DIR"), "preamble.md"), "")
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(f.home, "config"))
	t.Setenv("CX_SNAPSHOT_STORE", filepath.Join(f.home, "snapshots"))
	t.Setenv("CX_DEFAULT_HOST", "local")
	t.Setenv("GOWORK", "off")

	design := filepath.Join(f.home, "design")
	master := filepath.Join(f.home, "code")
	redesign := filepath.Join(f.home, "code-redesign")
	git := func(repo string, args ...string) string {
		t.Helper()
		return strings.TrimSpace(string(cliOutput(t, 0, nil, "git", append([]string{"-C", repo}, args...)...)))
	}
	commit := func(repo, message string) string {
		t.Helper()
		git(repo, "add", ".")
		git(repo, "-c", "user.name=fixture", "-c", "user.email=fixture@invalid", "commit", "-qm", message)
		return git(repo, "rev-parse", "HEAD")
	}
	for _, repo := range []string{design, master} {
		snapWriteTest(t, filepath.Join(repo, "base.txt"), "base\n")
		git(repo, "init", "-q", "-b", "master")
	}
	snapWriteTest(t, filepath.Join(design, ".gitattributes"), "line.txt text\n")
	snapWriteTest(t, filepath.Join(design, ".gitignore"), "fixture.local\n")
	snapWriteTest(t, filepath.Join(design, "line.txt"), "baseline\n")
	snapWriteTest(t, filepath.Join(design, "subdir", "design.txt"), "subdir\n")
	designBase := commit(design, "baseline")
	masterHead := commit(master, "baseline")
	git(master, "worktree", "add", "-q", "-b", "redesign", redesign)
	snapWriteTest(t, filepath.Join(redesign, "base.txt"), "redesign\n")
	redesignHead := commit(redesign, "redesign")
	snapWriteTest(t, filepath.Join(design, "subdir", "design.txt"), "design revision\n")
	designHead := commit(design, "design revision")

	snapWriteTest(t, filepath.Join(redesign, "base.txt"), "uncommitted change\n")
	snapWriteTest(t, filepath.Join(design, "base.txt"), "staged change\n")
	git(design, "add", "base.txt")
	snapWriteTest(t, filepath.Join(design, "base.txt"), "base\n")
	snapWriteTest(t, filepath.Join(design, "line.txt"), "baseline\r\n")
	snapWriteTest(t, filepath.Join(design, "fixture.local"), "intentionally included\n")

	cliOutput(t, 0, nil, f.cx, "project", "init", "master", "--repo", design, "--repo", master, "--include", "code:base.txt")
	cliOutput(t, 0, nil, f.cx, "project", "init", "redesign", "--repo", design, "--repo", redesign, "--include", "design:fixture.local")
	if help := cliOutput(t, 0, nil, f.cx, "snapshot", "--help"); !strings.Contains(string(help), " -json\n") {
		t.Fatalf("snapshot help omits --json: %s", help)
	}
	input := filepath.Join(design, "subdir")
	report := func(project string, flags ...string) snapshotReport {
		t.Helper()
		raw := cliOutput(t, 0, nil, f.cx, append([]string{"snapshot", input, "--project", project, "--json"}, flags...)...)
		var got snapshotReport
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("snapshot report: %s (%v)", raw, err)
		}
		if !snapHex(string(got.Snapshot), 64) || got.Main != "design" || len(got.Repositories) != 2 {
			t.Fatalf("snapshot report header: %s", raw)
		}
		return got
	}
	checkRepo := func(row snapshotRepositoryInfo, source, head, history string, sourceDirty, frozenDirty bool, shallow ...string) {
		t.Helper()
		if row.Path != filepath.Base(source) || row.Source != canonicalPath(source) || row.SourceHead == nil || *row.SourceHead != head ||
			row.FrozenOID == head || !snapOID(row.FrozenOID) || !snapOID(row.FrozenTree) || row.History != history || !slices.Equal(row.Shallow, shallow) ||
			row.SourceDirty == nil || *row.SourceDirty != sourceDirty || row.FrozenDirty == nil || *row.FrozenDirty != frozenDirty {
			t.Fatalf("snapshot repository %s: %+v", source, row)
		}
	}
	selectedMaster := report("master")
	checkRepo(selectedMaster.Repositories[0], master, masterHead, "none", false, false)
	checkRepo(selectedMaster.Repositories[1], design, designHead, "none", true, false)
	snapWriteTest(t, filepath.Join(master, "base.txt"), "tracked include change\n")
	changedMaster := report("master")
	checkRepo(changedMaster.Repositories[0], master, masterHead, "none", true, true)
	if !slices.Equal(changedMaster.Repositories[0].Include, []string{"base.txt"}) {
		t.Fatalf("tracked snapshot include: %+v", changedMaster.Repositories[0])
	}

	none := report("redesign")
	checkRepo(none.Repositories[0], redesign, redesignHead, "none", true, true)
	checkRepo(none.Repositories[1], design, designHead, "none", true, true)
	if !slices.Equal(none.Repositories[1].Include, []string{"fixture.local"}) {
		t.Fatalf("snapshot include: %+v", none.Repositories[1])
	}
	manifest, err := loadSnapshot(none.Snapshot)
	if err != nil {
		t.Fatal(err)
	}
	store, err := snapStore()
	if err != nil {
		t.Fatal(err)
	}
	bare := manifest.Repositories[1].bare(store)
	if tree := git(bare, "rev-parse", none.Repositories[1].FrozenOID+"^{tree}"); tree != none.Repositories[1].FrozenTree {
		t.Fatalf("frozen tree = %s, want %s", none.Repositories[1].FrozenTree, tree)
	}
	for name, want := range map[string]string{"line.txt": "baseline\r\n", "base.txt": "base\n", "fixture.local": "intentionally included\n"} {
		raw := cliOutput(t, 0, nil, "git", "-C", bare, "show", none.Repositories[1].FrozenOID+":"+name)
		if string(raw) != want {
			t.Fatalf("frozen %s = %q, want %q", name, raw, want)
		}
	}
	if raw := cliOutput(t, 0, nil, f.cx, "snapshot", input, "--project", "redesign"); string(raw) != string(none.Snapshot)+"\n" {
		t.Fatalf("plain snapshot ID differs: %q vs %s", raw, none.Snapshot)
	}
	cliOutput(t, 2, nil, f.cx, "snapshot", input, "--json", "--snapshot", string(none.Snapshot))

	full := report("redesign", "--with-history")
	checkRepo(full.Repositories[0], redesign, redesignHead, "full", true, true)
	checkRepo(full.Repositories[1], design, designHead, "full", true, true)
	limited := report("redesign", "--with-history", designBase+"..HEAD")
	checkRepo(limited.Repositories[0], redesign, redesignHead, "limited", true, true, redesignHead)
	checkRepo(limited.Repositories[1], design, designHead, "limited", true, true, designBase)

	// The source index is observational. Resetting the staged-only change and
	// retaining the normalized CRLF content produces the same frozen snapshot.
	git(design, "restore", "--staged", "--", "base.txt")
	cleanSource := report("redesign")
	checkRepo(cleanSource.Repositories[1], design, designHead, "none", false, true)
	if cleanSource.Snapshot != none.Snapshot {
		t.Fatalf("source index changed the frozen snapshot: %s vs %s", cleanSource.Snapshot, none.Snapshot)
	}

	plain := filepath.Join(f.home, "plain")
	snapWriteTest(t, filepath.Join(plain, "notes.txt"), "notes\n")
	raw := cliOutput(t, 0, nil, f.cx, "snapshot", plain, "--json")
	var standalone snapshotReport
	if err := json.Unmarshal(raw, &standalone); err != nil || len(standalone.Repositories) != 1 {
		t.Fatalf("standalone snapshot report: %s (%v)", raw, err)
	}
	row := standalone.Repositories[0]
	if row.Source != canonicalPath(plain) || row.SourceHead != nil || row.SourceDirty != nil || row.FrozenDirty != nil || row.History != "none" || !snapOID(row.FrozenTree) {
		t.Fatalf("standalone repository: %+v", row)
	}

	t.Setenv("FIXMODE", "usage-advisory")
	for _, tc := range []struct {
		report  snapshotReport
		project string
		source  string
		tag     string
	}{
		{none, "redesign", input, "history-none"},
		{limited, "redesign", input, "history-limited"},
		{standalone, "p", plain, "no-git"},
	} {
		t.Setenv("FIXTURE_EXPECT_SNAPSHOT", string(tc.report.Snapshot))
		id := tc.project + "/" + tc.tag
		work := filepath.Join(state, ".work", filepath.FromSlash(id))
		cliOutput(t, 0, nil, f.cx, "run", "local", tc.source, tc.tag, prompt, "--snapshot", string(tc.report.Snapshot), "--project", tc.project, "--context", "none")
		t.Cleanup(func() { cliOutput(t, 0, nil, f.cx, "close", "local:"+id) })
		t.Cleanup(func() {
			if !t.Failed() {
				return
			}
			for _, log := range []string{"progress.log", "server.stderr.log"} {
				if data, err := os.ReadFile(filepath.Join(state, filepath.FromSlash(id), log)); err == nil {
					t.Logf("%s %s:\n%s", id, log, data)
				}
			}
		})
		cliOutput(t, 0, nil, f.cx, "result", "local:"+id, "--wait", "--turn", "1", "--timeout", "20s")
		data, err := os.ReadFile(snapshotProvenancePath(work, tc.report.Snapshot))
		if err != nil {
			t.Fatal(err)
		}
		var got snapshotProvenance
		if err = json.Unmarshal(data, &got); err != nil {
			t.Fatal(err)
		}
		if got.Snapshot != tc.report.Snapshot || got.Main != tc.report.Main || len(got.Repositories) != len(tc.report.Repositories) {
			t.Fatalf("agent snapshot provenance: %s", data)
		}
		for i, repo := range tc.report.Repositories {
			if !reflect.DeepEqual(got.Repositories[i], repo.snapshotRepositoryProvenance) || strings.Contains(string(data), repo.Source) {
				t.Fatalf("repository provenance for %s: %s", repo.Path, data)
			}
		}
		if tc.tag == "history-none" {
			cwd := filepath.Join(work, "work", "tree", tc.report.Main)
			if head := git(cwd, "rev-parse", "HEAD"); head == designHead {
				t.Fatalf("expected synthetic checkout HEAD, got %s", head)
			}
		}
	}
}

func TestSubmitReportsOnlyFrozenAdditions(t *testing.T) {
	f := newControllerFixture(t)
	t.Setenv("CX_SNAPSHOT_STORE", filepath.Join(f.home, "snapshots"))
	t.Setenv("GOWORK", "off")
	src := filepath.Join(f.home, "source")
	snapWriteTest(t, filepath.Join(src, "tracked"), "base\n")
	cliOutput(t, 0, nil, "git", "-C", src, "init", "-q")
	cliOutput(t, 0, nil, "git", "-C", src, "add", ".")
	cliOutput(t, 0, nil, "git", "-C", src, "-c", "user.name=fixture", "-c", "user.email=test@invalid", "commit", "-qm", "base")
	cliOutput(t, 0, nil, f.cx, "project", "init", "frozen", "--repo", src)
	snapWriteTest(t, filepath.Join(src, "draft"), "draft\n")
	freeze := func(flags ...string) string {
		t.Helper()
		return strings.TrimSpace(string(cliOutput(t, 0, nil, f.cx, append([]string{"snapshot", src, "--project", "frozen"}, flags...)...)))
	}
	committed, dirty := freeze("--committed"), freeze()
	if err := os.Remove(filepath.Join(src, "draft")); err != nil {
		t.Fatal(err)
	}
	snapWriteTest(t, filepath.Join(src, "later"), "later\n")
	for _, tc := range []struct {
		tag       string
		flags     []string
		check     string
		wantDraft bool
	}{
		{"reuse", []string{"--snapshot", committed}, "test ! -e draft", false},
		{"direct", []string{"--committed"}, "test ! -e draft", false},
		{"dirty", []string{"--snapshot", dirty}, "test -f draft", true},
	} {
		args := append([]string{"run", "local", src, tc.tag, "--project", "frozen", "--cmd", "--timeout", "10s"}, tc.flags...)
		_, diag := cliStreams(t, 0, nil, f.cx, append(args, "--", "sh", "-c", "test ! -e later && "+tc.check)...)
		if strings.Contains(diag, "later") || strings.Contains(diag, "using frozen worktree") || strings.Contains(diag, "draft") != tc.wantDraft {
			t.Fatalf("%s: %s", tc.tag, diag)
		}
		cliOutput(t, 0, nil, f.cx, "wait", "local:frozen/"+tc.tag, "--timeout", "20s")
	}
}
