package main

import (
	"encoding/json"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestSnapshotJSONSelectedWorktrees(t *testing.T) {
	f := newControllerFixture(t)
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
			row.FrozenOID == head || !snapOID(row.FrozenOID) || row.History != history || !slices.Equal(row.Shallow, shallow) ||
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
	if row.Source != canonicalPath(plain) || row.SourceHead != nil || row.SourceDirty != nil || row.FrozenDirty != nil || row.History != "none" {
		t.Fatalf("standalone repository: %+v", row)
	}
}
