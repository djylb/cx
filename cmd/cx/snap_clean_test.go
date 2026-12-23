package main

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestFrozenChangeAfterSourceMoves(t *testing.T) {
	ctx := snapTestCtx(t)
	dir := t.TempDir()
	g := snapGit{ctx: ctx, dir: dir}
	run := func(args ...string) {
		t.Helper()
		if _, err := g.get(args...); err != nil {
			t.Fatal(err)
		}
	}
	commit := func() {
		t.Helper()
		run("add", "-A")
		run("-c", "user.name=test", "-c", "user.email=test@invalid", "commit", "-qm", "fixture")
	}
	freeze := func() SnapshotRepo {
		t.Helper()
		_, m, err := Freeze(ctx, dir, FreezeOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return m.Repositories[0]
	}
	const name = "dir/[wrapper].cmd"
	path := filepath.Join(dir, filepath.FromSlash(name))
	attrs := filepath.Join(dir, ".gitattributes")
	snapWriteTest(t, attrs, "*.cmd text eol=crlf\n")
	snapWriteTest(t, path, "first\r\n")
	for _, other := range []string{"a.cmd", "dir/with spaces.cmd", "last.cmd"} {
		snapWriteTest(t, filepath.Join(dir, filepath.FromSlash(other)), "unchanged\r\n")
	}
	snapWriteTest(t, filepath.Join(dir, "ordinary"), "omitted from the temporary checkout\n")
	run("init", "-q")
	commit()
	check := func(r SnapshotRepo, want string) {
		t.Helper()
		if got, _, err := r.frozenChange(g); err != nil || got != want {
			t.Fatalf("frozen change = %q, %v; want %q", got, err, want)
		}
	}
	clean := freeze()
	if runtime.GOOS != "windows" {
		run("config", "core.filemode", "true")
		if err := os.Chmod(path, 0700); err != nil {
			t.Fatal(err)
		}
		check(freeze(), name)
		if err := os.Chmod(path, 0600); err != nil {
			t.Fatal(err)
		}
	}
	snapWriteTest(t, path, "edited\r\n")
	modified := freeze()
	// Reuse the old snapshots from a different, now-clean HEAD. The raw
	// contents, Git attributes, and current base all differ from the first.
	snapWriteTest(t, attrs, "*.cmd -text\n")
	commit()
	check(clean, "")
	check(modified, name)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	check(freeze(), name)
	run("restore", "--", name)
	snapWriteTest(t, filepath.Join(dir, "extra"), "included\n")
	check(freeze(), "extra")
}
