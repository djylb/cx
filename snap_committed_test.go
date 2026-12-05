package main

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestFreezeCommittedIgnoresWorkingTree(t *testing.T) {
	ctx := snapTestCtx(t)
	repo := t.TempDir()
	git := func(args ...string) {
		t.Helper()
		if _, err := (snapGit{ctx: ctx, dir: repo}).get(args...); err != nil {
			t.Fatal(err)
		}
	}
	git("init", "-q")
	if _, _, err := Freeze(ctx, repo, FreezeOptions{Committed: true}); err == nil || !strings.Contains(err.Error(), "requires a commit") {
		t.Fatalf("unborn HEAD error = %v", err)
	}
	snapWriteTest(t, filepath.Join(repo, "a.txt"), "committed")
	git("add", "a.txt")
	git("-c", "user.name=fixture", "-c", "user.email=fixture@invalid", "commit", "-qm", "base")
	clean, _, err := Freeze(ctx, repo, FreezeOptions{Committed: true})
	if err != nil {
		t.Fatal(err)
	}
	snapWriteTest(t, filepath.Join(repo, "a.txt"), "edit in progress")
	snapWriteTest(t, filepath.Join(repo, "new.txt"), "untracked")
	dirty, _, err := Freeze(ctx, repo, FreezeOptions{Committed: true})
	if err != nil {
		t.Fatal(err)
	}
	if dirty != clean {
		t.Fatalf("committed snapshot changed with working-tree edits: %s != %s", dirty, clean)
	}
	working, _, err := Freeze(ctx, repo, FreezeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if working == clean {
		t.Fatal("default snapshot ignored working-tree edits")
	}
}
