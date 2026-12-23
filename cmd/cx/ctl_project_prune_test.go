package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestControllerProjectPrune(t *testing.T) {
	f := newControllerFixture(t)
	t.Setenv("CX_PROJECT", "")
	app := filepath.Join(f.home, "app")
	contextDir := filepath.Join(f.home, "context")
	gone := filepath.Join(f.home, "missing-worktree")
	cliOutput(t, 0, nil, "git", "init", "-q", app)
	snapWriteTest(t, filepath.Join(contextDir, "input.txt"), "fixture input\n")
	dir, err := projectDirectory()
	if err != nil {
		t.Fatal(err)
	}
	member := func(path string, readonly bool) string {
		return fmt.Sprintf("\n[[repositories]]\npath = %q\nreadonly = %t\n", filepath.ToSlash(path), readonly)
	}
	mixed := "# archived only when every member is missing\nfuture_setting = 'keep'\n" + member(app, false) + member(gone, false)
	onlyContext := member(gone, false) + member(contextDir, true) + "future_member_setting = 'keep'\n"
	fullyStale := "# recover this whole file\n" + member(gone, false)
	for name, definition := range map[string]string{"demo": mixed, "inputs": onlyContext, "stale": fullyStale} {
		snapWriteTest(t, filepath.Join(dir, name+".toml"), definition)
	}
	_, diag := cliStreams(t, 2, nil, f.cx, "run", "local", app, "invalid", "--cmd", "--", "true")
	for _, want := range []string{`project "demo"`, gone, "cx project prune --apply"} {
		if !strings.Contains(diag, want) {
			t.Fatalf("missing %q in submission error: %s", want, diag)
		}
	}
	t.Setenv("CX_SESSION", "")
	_, diag = cliStreams(t, 2, nil, f.cx, "run", "local", "demo", "invalid", "--cmd", "--", "true")
	if !strings.Contains(diag, "cx run HOST DIR TAG --project demo") {
		t.Fatalf("project used as DIR: %s", diag)
	}
	preview := string(cliOutput(t, 0, nil, f.cx, "project", "prune"))
	for _, want := range []string{"demo: missing member", "inputs: only read-only context members would remain", "stale: all members are missing"} {
		if !strings.Contains(preview, want) {
			t.Fatalf("missing %q in prune preview: %s", want, preview)
		}
	}
	for name, want := range map[string]string{"demo": mixed, "inputs": onlyContext, "stale": fullyStale} {
		if data, readErr := os.ReadFile(filepath.Join(dir, name+".toml")); readErr != nil || string(data) != want {
			t.Fatalf("dry run changed %s: %s (%v)", name, data, readErr)
		}
	}
	if _, err = os.Stat(filepath.Join(dir, ".pruned")); !os.IsNotExist(err) {
		t.Fatalf("dry run created an archive: %v", err)
	}
	applied := string(cliOutput(t, 0, nil, f.cx, "project", "prune", "--apply"))
	if !strings.Contains(applied, "inputs: only read-only context members remain") {
		t.Fatalf("missing context-only diagnostic: %s", applied)
	}
	for _, name := range []string{"demo", "inputs"} {
		if data := cliOutput(t, 0, nil, f.cx, "project", "show", name); !bytes.Contains(data, []byte(`"keep"`)) ||
			bytes.Contains(data, []byte("missing-worktree")) {
			t.Fatalf("pruned %s: %s", name, data)
		}
	}
	if _, err = os.Stat(filepath.Join(dir, "stale.toml")); !os.IsNotExist(err) {
		t.Fatalf("fully stale project still defined: %v", err)
	}
	archives, err := filepath.Glob(filepath.Join(dir, ".pruned", "*", "stale.toml"))
	if err != nil || len(archives) != 1 {
		t.Fatalf("archives: %v (%v)", archives, err)
	}
	if data, readErr := os.ReadFile(archives[0]); readErr != nil || string(data) != fullyStale {
		t.Fatalf("archive: %s (%v)", data, readErr)
	}
	if data := cliOutput(t, 0, nil, f.cx, "project", "prune"); len(data) != 0 {
		t.Fatalf("prune remained pending: %s", data)
	}
}
