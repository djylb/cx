package main

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestHostTempDirHoldsJobTemp(t *testing.T) {
	root, base := t.TempDir(), canonicalPath(t.TempDir())
	dir := filepath.Join(root, "p", "job")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := writeJSON(filepath.Join(root, hostConfigName), map[string]any{"slots": map[string]int{"agent": 1}, "temp_dir": filepath.Join(base, "cx")}); err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(base, "cx", "unrelated")
	if err := os.MkdirAll(other, 0700); err != nil {
		t.Fatal(err)
	}
	r := runner{root: root, dir: dir, c: config{}}
	if err := r.prepareJobTemp(); err != nil {
		t.Fatal(err)
	}
	tmp, err := jobTempPath(dir)
	if err != nil || filepath.Dir(tmp) != filepath.Join(base, "cx") {
		t.Fatalf("job temp = %q, %v", tmp, err)
	}
	if !slices.Contains(r.c.localEnv, "TMPDIR="+tmp) || !slices.Contains(r.c.Roots, tmp) {
		t.Fatalf("environment %v or roots %v do not name %s", r.c.localEnv, r.c.Roots, tmp)
	}
	if err = os.WriteFile(filepath.Join(tmp, "file"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	// A resumed job keeps its directory even if the host setting changed.
	if err = os.Remove(filepath.Join(root, hostConfigName)); err != nil {
		t.Fatal(err)
	}
	if again, againErr := ensureJobTemp(root, dir); againErr != nil || again != tmp {
		t.Fatalf("second use = %q, %v; want %q", again, againErr, tmp)
	}
	if err = removeJobTemp(t.Context(), dir); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{tmp, filepath.Join(dir, jobTempRecord)} {
		if _, err = os.Lstat(path); !os.IsNotExist(err) {
			t.Errorf("%s remains: %v", path, err)
		}
	}
	if _, err = os.Stat(other); err != nil {
		t.Errorf("unrelated directory was removed: %v", err)
	}
}

func TestRemoveJobTempRefusesForeignDirectory(t *testing.T) {
	dir, foreign := t.TempDir(), t.TempDir()
	if err := writeJSON(filepath.Join(dir, jobTempRecord), foreign); err != nil {
		t.Fatal(err)
	}
	if err := removeJobTemp(t.Context(), dir); err == nil {
		t.Error("removed a directory cx did not create")
	}
	if _, err := os.Stat(foreign); err != nil {
		t.Error(err)
	}
}

func TestHostTempDirMustBeAbsolute(t *testing.T) {
	root := t.TempDir()
	if err := writeJSON(filepath.Join(root, hostConfigName), map[string]any{"slots": map[string]int{"agent": 1}, "temp_dir": "tmp"}); err != nil {
		t.Fatal(err)
	}
	if _, err := readHostConfig(root); err == nil {
		t.Error("accepted a relative temp_dir")
	}
}
