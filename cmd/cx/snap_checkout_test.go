package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSnapshotCommitIsolation(t *testing.T) {
	ctx := snapTestCtx(t)
	src := t.TempDir()
	snapWriteTest(t, filepath.Join(src, "tracked"), "baseline\n")
	git := func(dir string, args ...string) string {
		t.Helper()
		out, err := (snapGit{ctx: ctx, dir: dir}).get(args...)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	_, m, err := Freeze(ctx, src, FreezeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	r := m.Repositories[0]
	store, err := snapStore()
	if err != nil {
		t.Fatal(err)
	}
	mirror := r.bare(store)
	gc := func() {
		t.Helper()
		// Exercise direct mirror maintenance, without snapGit's command options.
		if _, gcErr := snapCommand(ctx, mirror, nil, nil, "git", "-c", "gc.cruftPacks=false", "gc", "--prune=now"); gcErr != nil {
			t.Fatal(gcErr)
		}
	}
	refs := git(mirror, "for-each-ref", "refs/snapshots/")
	job := t.TempDir()
	main, err := Materialize(ctx, job, m, store)
	if err != nil {
		t.Fatal(err)
	}
	sibling, err := Materialize(ctx, t.TempDir(), m, store)
	if err != nil {
		t.Fatal(err)
	}
	if dir, gitErr := privateCheckoutGitDir(main.Source); gitErr != nil || dir != filepath.Join(main.Source, ".git") {
		t.Fatalf("private Git directory = %q, %v", dir, gitErr)
	}
	alt, err := os.ReadFile(filepath.Join(main.Source, ".git", "objects", "info", "alternates"))
	if err != nil || string(alt) != filepath.ToSlash(filepath.Join(mirror, "objects"))+"\n" {
		t.Fatalf("alternates = %q, %v", alt, err)
	}
	objects, err := os.ReadDir(filepath.Join(main.Source, ".git", "objects"))
	if err != nil || len(objects) != 2 {
		t.Fatalf("checkout copied objects: %v, %v", objects, err)
	}
	physicalJob, err := filepath.EvalSymlinks(job)
	if err != nil {
		t.Fatal(err)
	}
	pins := checkoutPinPrefix(physicalJob)
	if got := git(mirror, "rev-parse", pins+r.OID); got != r.OID {
		t.Fatalf("initial pin = %s, want %s", got, r.OID)
	}
	var turns []SnapshotResult
	for _, content := range []string{"first turn\n", "second turn\n"} {
		snapWriteTest(t, filepath.Join(main.Source, "tracked"), content)
		git(main.Source, "add", "tracked")
		git(main.Source, "-c", "user.name=fixture", "-c", "user.email=fixture@invalid", "commit", "-qm", "job change")
		head := git(main.Source, "rev-parse", "HEAD")
		for _, dir := range []string{mirror, sibling.Source} {
			if _, objectErr := (snapGit{ctx: ctx, dir: dir}).get("cat-file", "-t", head); objectErr == nil {
				t.Fatalf("job commit %s leaked into %s", head, dir)
			}
		}
		result, collectErr := Collect(ctx, job)
		if collectErr != nil || len(result.Repositories) != 1 {
			t.Fatalf("collect committed change: %+v, %v", result, collectErr)
		}
		turns = append(turns, result)
	}
	if git(mirror, "for-each-ref", "refs/snapshots/") != refs || git(sibling.Source, "rev-parse", "HEAD") != r.OID {
		t.Fatal("commits changed the mirror refs or the sibling HEAD")
	}
	output := t.TempDir()
	patch, err := incrementalPatch(ctx, store, turns[0].Dir, turns[1].Dir, output, 0, r,
		turnPatch{SnapshotPatch: turns[0].Repositories[0]}, turnPatch{SnapshotPatch: turns[1].Repositories[0]})
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(output, patch.Patch))
	if err != nil || !strings.Contains(string(data), "-first turn\n+second turn\n") || strings.Contains(string(data), "baseline") {
		t.Fatalf("incremental patch: %s (%v)", data, err)
	}

	snapWriteTest(t, filepath.Join(src, "upstream"), "refreshed\n")
	newSnapshot, next, err := Freeze(ctx, src, FreezeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	baseline := jobBaseline{refreshRequest: refreshRequest{Snapshot: newSnapshot}, FromTurn: 3, Request: "refresh-test"}
	if question, err := refreshCheckout(ctx, job, baseline); err != nil || question != "" {
		t.Fatalf("refresh after committed changes: %q, %v", question, err)
	}
	if head := git(main.Source, "rev-parse", "HEAD"); head != next.Repositories[0].OID {
		t.Fatalf("refreshed HEAD = %s, want %s", head, next.Repositories[0].OID)
	}
	if got, err := os.ReadFile(filepath.Join(main.Source, "tracked")); err != nil || string(got) != "second turn\n" {
		t.Fatalf("refresh lost committed changes: %q, %v", got, err)
	}
	if got := git(mirror, "for-each-ref", "--format=%(objectname)", pins); !strings.Contains(got, r.OID) || !strings.Contains(got, next.Repositories[0].OID) {
		t.Fatalf("refresh pins = %q", got)
	}
	// Simulate expired publication refs. Only the checkout pins keep these
	// commits available through mirror maintenance.
	for _, oid := range []string{r.OID, next.Repositories[0].OID} {
		git(mirror, "update-ref", "-d", "refs/snapshots/"+oid)
	}
	gc()
	for _, oid := range []string{r.OID, next.Repositories[0].OID} {
		if kind := git(main.Source, "cat-file", "-t", oid); kind != "commit" {
			t.Fatalf("missing pinned commit %s: %s", oid, kind)
		}
	}
	if err := cleanPrivateWork(ctx, job, filepath.Join(job, "scripts")); err != nil {
		t.Fatal(err)
	}
	if got := git(mirror, "for-each-ref", pins); got != "" {
		t.Fatalf("clean left pins: %s", got)
	}
	gc()
	if git(sibling.Source, "rev-parse", "HEAD") != r.OID {
		t.Fatal("cleaning a private checkout changed the sibling HEAD")
	}
	if kind := git(sibling.Source, "cat-file", "-t", r.OID); kind != "commit" {
		t.Fatalf("cleaning one checkout lost a sibling's object: %s", kind)
	}
	if _, objectErr := (snapGit{ctx: ctx, dir: mirror}).get("cat-file", "-t", next.Repositories[0].OID); objectErr == nil {
		t.Fatal("the expired refresh commit remains reachable after cleanup")
	}
}

func TestLegacySnapshotWorktreeRefreshAndClean(t *testing.T) {
	ctx := snapTestCtx(t)
	src := t.TempDir()
	snapWriteTest(t, filepath.Join(src, "tracked"), "baseline\n")
	_, m, err := Freeze(ctx, src, FreezeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	store, err := snapStore()
	if err != nil {
		t.Fatal(err)
	}
	job := t.TempDir()
	r := m.Repositories[0]
	dst := filepath.Join(job, "work", "tree", r.Path)
	manifest, err := snapJSON(m)
	if err != nil {
		t.Fatal(err)
	}
	if writeErr := snapImmutable(filepath.Join(job, "input", "manifest.json"), manifest); writeErr != nil {
		t.Fatal(writeErr)
	}
	mirror := snapGit{ctx: ctx, dir: r.bare(store)}
	if checkoutErr := mirror.worktree("add", "-q", "--detach", dst, r.OID); checkoutErr != nil {
		t.Fatal(checkoutErr)
	}
	snapWriteTest(t, filepath.Join(dst, "job"), "old checkout edit\n")
	snapWriteTest(t, filepath.Join(src, "upstream"), "refreshed\n")
	sid, _, err := Freeze(ctx, src, FreezeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	baseline := jobBaseline{refreshRequest: refreshRequest{Snapshot: sid}, FromTurn: 2, Request: "legacy-refresh-test"}
	if question, refreshErr := refreshCheckout(ctx, job, baseline); refreshErr != nil || question != "" {
		t.Fatalf("legacy refresh: %q, %v", question, refreshErr)
	}
	result, err := Collect(ctx, job)
	if err != nil || len(result.Repositories) != 1 {
		t.Fatalf("collect legacy checkout: %+v, %v", result, err)
	}
	data, err := os.ReadFile(filepath.Join(result.Dir, result.Repositories[0].Patch))
	if err != nil || !strings.Contains(string(data), "+old checkout edit") || strings.Contains(string(data), "+refreshed") {
		t.Fatalf("legacy patch: %s (%v)", data, err)
	}
	if err := cleanPrivateWork(ctx, job, filepath.Join(job, "scripts")); err != nil {
		t.Fatal(err)
	}
	if list, err := mirror.get("worktree", "list", "--porcelain"); err != nil || strings.Contains(list, filepath.ToSlash(dst)) {
		t.Fatalf("legacy registration remains: %s (%v)", list, err)
	}
}
