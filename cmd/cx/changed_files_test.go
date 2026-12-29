package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestChangedFilesSource(t *testing.T) {
	dir := t.TempDir()
	check := func(s status, want int, source string) {
		t.Helper()
		got := s.changedFiles(dir)
		count := -1
		if got.ChangedFiles != nil {
			count = *got.ChangedFiles
		}
		if count != want || got.ChangedFilesSource != source {
			t.Fatalf("got %d from %s, want %d from %s", count, got.ChangedFilesSource, want, source)
		}
	}
	idle := status{Engine: "codex", State: "done", TurnStatus: "failed", Turn: "one", LastCompleted: "one", Finished: 1}
	check(idle, 0, engineFileCountSource) // no snapshot checkout
	if err := os.MkdirAll(filepath.Join(dir, "work", "tree"), 0o700); err != nil {
		t.Fatal(err)
	}
	check(idle, -1, unsealedFileCountSource)
	reported := idle
	reported.ChangedFiles = 2
	check(reported, 2, engineFileCountSource)
	running := idle
	running.State, running.TurnStatus = "running", "inProgress"
	check(running, 0, engineFileCountSource)

	folder := filepath.Join(dir, "result", "turn-1")
	if err := os.MkdirAll(folder, 0o700); err != nil {
		t.Fatal(err)
	}
	sealed := turnResult{Turn: 1, Repositories: []turnPatch{{}, {}}}
	sealed.Repositories[0].Files, sealed.Repositories[1].Files = 36, 3
	if err := writeJSON(filepath.Join(folder, "result.json"), sealed); err != nil {
		t.Fatal(err)
	}
	check(reported, 39, sealedFileCountSource)
}
