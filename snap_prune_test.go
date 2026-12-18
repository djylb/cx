package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPruneSnapshotsKeepsReferencedOnes(t *testing.T) {
	ctx := snapTestCtx(t)
	home := t.TempDir()
	t.Setenv("CX_HOME", filepath.Join(home, "cache"))
	t.Setenv("CXRUN_STATE", filepath.Join(home, "state"))
	app := snapWorkspaceFixture(t, ctx)
	t.Setenv("GOWORK", filepath.Join(app, "go.work"))
	kept, keptManifest, err := Freeze(ctx, app, FreezeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	snapWriteTest(t, filepath.Join(app, "state"), "second version\n")
	dropped, droppedManifest, err := Freeze(ctx, app, FreezeOptions{})
	if err != nil || dropped == kept {
		t.Fatalf("second freeze: %s %v", dropped, err)
	}
	store, err := snapStore()
	if err != nil {
		t.Fatal(err)
	}
	// Only the first snapshot has a job record.
	snapWriteTest(t, filepath.Join(home, "cache", "submissions", "local", "p", "job", "input.json"), `{"Snapshot":"`+string(kept)+`"}`)
	old := time.Now().Add(-48 * time.Hour)
	age := func() {
		t.Helper()
		for _, id := range []SnapshotID{kept, dropped} {
			if chErr := os.Chtimes(filepath.Join(store, "manifests", string(id)+".json"), old, old); err != nil && !os.IsNotExist(chErr) {
				t.Fatal(chErr)
			}
		}
		touched, _ := filepath.Glob(filepath.Join(store, "repos", "*.git", snapshotTouchDir, "*"))
		for _, path := range touched {
			if chErr := os.Chtimes(path, old, old); chErr != nil {
				t.Fatal(chErr)
			}
		}
	}
	app0, gone := keptManifest.Repositories[0], droppedManifest.Repositories[0]
	hasRef := func(r SnapshotRepo) bool {
		_, refErr := (snapGit{ctx: ctx, dir: r.bare(store)}).get("rev-parse", "--verify", "refs/snapshots/"+r.OID)
		return refErr == nil
	}

	// Fresh snapshots stay even without a record.
	if fresh, freshErr := pruneSnapshots(ctx, true, snapshotPruneGrace); freshErr != nil || fresh.PrunedManifests != 0 || !hasRef(gone) {
		t.Fatalf("fresh prune: %+v %v", fresh, freshErr)
	}
	age()
	preview, err := pruneSnapshots(ctx, false, snapshotPruneGrace)
	if err != nil || preview.PrunedManifests != 1 || preview.PrunedRefs == 0 || !hasRef(gone) {
		t.Fatalf("preview: %+v %v", preview, err)
	}
	// A ref touched by a freeze that has not written its manifest yet stays.
	if err = touchSnapshotRef(gone.bare(store), gone.OID); err != nil {
		t.Fatal(err)
	}
	if held, heldErr := pruneSnapshots(ctx, true, snapshotPruneGrace); heldErr != nil || !hasRef(gone) || held.PrunedManifests != 0 {
		t.Fatalf("recently touched ref removed: %+v %v", held, heldErr)
	}
	age()
	report, err := pruneSnapshots(ctx, true, snapshotPruneGrace)
	if err != nil || report.PrunedManifests != 1 || len(report.Warnings) != 0 {
		t.Fatalf("prune: %+v %v", report, err)
	}
	if hasRef(gone) || !hasRef(app0) {
		t.Fatalf("refs after prune: dropped kept=%v, referenced kept=%v", hasRef(gone), hasRef(app0))
	}
	if _, err = os.Stat(filepath.Join(store, "manifests", string(dropped)+".json")); !os.IsNotExist(err) {
		t.Fatalf("unused manifest remains: %v", err)
	}
	// The referenced snapshot still materializes.
	if _, err = Materialize(ctx, t.TempDir(), keptManifest, ""); err != nil {
		t.Fatalf("materialize kept snapshot: %v", err)
	}
	if _, err = loadSnapshot(kept); err != nil {
		t.Fatal(err)
	}
	if err = ctlSnapshotPrune(ctx, []string{"--keep-recent", "1h"}); err != nil {
		t.Fatal(err)
	}
	if err = ctlSnapshotPrune(ctx, []string{"--keep-recent"}); err == nil || !strings.Contains(err.Error(), "duration") {
		t.Fatalf("missing duration: %v", err)
	}
}
