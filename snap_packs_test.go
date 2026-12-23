package main

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

func TestMergeSnapshotPacks(t *testing.T) {
	bare := filepath.Join(t.TempDir(), "mirror.git")
	g := snapGit{ctx: t.Context(), dir: t.TempDir()}
	if _, err := g.get("init", "-q", "--bare", bare); err != nil {
		t.Fatal(err)
	}
	g.dir = bare
	var blobs []string
	addPack := func() {
		t.Helper()
		oid, err := g.input([]byte(fmt.Sprintf("blob %d\n", len(blobs))), "hash-object", "-w", "--stdin")
		if err != nil {
			t.Fatal(err)
		}
		blobs = append(blobs, string(oid[:len(oid)-1]))
		if _, err = g.input(oid, "pack-objects", "--quiet", filepath.Join(bare, "objects", "pack", "pack")); err != nil {
			t.Fatal(err)
		}
	}
	// Loose copies would hide an object missing from the packs.
	dropLoose := func() {
		t.Helper()
		if _, err := g.get("prune-packed", "--quiet"); err != nil {
			t.Fatal(err)
		}
	}
	countPacks := func() int {
		t.Helper()
		found, err := filepath.Glob(filepath.Join(bare, "objects", "pack", "*.pack"))
		if err != nil {
			t.Fatal(err)
		}
		return len(found)
	}
	for range snapshotPackLimit - 1 {
		addPack()
	}
	if merged, err := mergeSnapshotPacks(t.Context(), bare); err != nil || merged || countPacks() != snapshotPackLimit-1 {
		t.Fatalf("below the limit: merged %t, %d packs, %v", merged, countPacks(), err)
	}
	addPack()
	dropLoose()
	// The snapshot sync performs the merge.
	if err := syncSnapshotRepo(t.Context(), bare); err != nil {
		t.Fatal(err)
	}
	if n := countPacks(); n != 1 {
		t.Fatalf("%d packs after the merge", n)
	}
	// Unreferenced objects survive too: a snapshot may be about to name them.
	out, err := g.input([]byte(strings.Join(blobs, "\n")+"\n"), "cat-file", "--batch-check")
	if err != nil || strings.Count(string(out), " blob ") != len(blobs) {
		t.Fatalf("objects lost: %s, %v", out, err)
	}
	if _, err := g.get("fsck", "--full", "--no-dangling"); err != nil {
		t.Fatal(err)
	}
}
