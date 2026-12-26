package main

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func TestInstallRemovesStagedNodes(t *testing.T) {
	f := newControllerFixture(t)
	dir := t.TempDir()
	data, err := os.ReadFile(f.cx)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := fileHash(f.cx)
	if err != nil {
		t.Fatal(err)
	}
	stage := uploadStagePrefix + digest
	old := time.Now().Add(-2 * stagedNodeAge)
	for name, stale := range map[string]bool{
		stage: false, stage + ".lock": false,
		uploadStagePrefix + "old": true, uploadStagePrefix + "old.lock": true, deltaStagePrefix + "old": true,
		uploadStagePrefix + "recent": false, "kept": true,
	} {
		path := filepath.Join(dir, name)
		if err = os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
		if stale {
			if err = os.Chtimes(path, old, old); err != nil {
				t.Fatal(err)
			}
		}
	}
	target := filepath.Join(t.TempDir(), "installed")
	cliOutput(t, 0, nil, f.cx, "node", "install", filepath.Join(dir, stage), target, digest)
	if got, hashErr := fileHash(target); hashErr != nil || got != digest {
		t.Fatalf("installed %s (%v)", got, hashErr)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	if want := []string{uploadStagePrefix + "recent", "kept"}; !slices.Equal(names, want) {
		t.Fatalf("left %v, want %v", names, want)
	}
}
