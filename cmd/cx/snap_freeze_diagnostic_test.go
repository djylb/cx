package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestSnapshotCLIReportsConcurrentChanges(t *testing.T) {
	f := newControllerFixture(t)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(f.home, "config"))
	store := filepath.Join(f.home, "snapshots")
	t.Setenv("CX_SNAPSHOT_STORE", store)
	t.Setenv("GOWORK", "off")
	source, sibling := filepath.Join(f.home, "alpha"), filepath.Join(f.home, "omega")
	for _, name := range []string{"content", "mode", "removed"} {
		snapWriteTest(t, filepath.Join(source, name), "baseline\n")
	}
	snapWriteTest(t, filepath.Join(sibling, "unchanged"), "baseline\n")
	for _, repo := range []string{source, sibling} {
		cliOutput(t, 0, nil, "git", "-C", repo, "init", "-q")
		cliOutput(t, 0, nil, "git", "-C", repo, "add", ".")
		cliOutput(t, 0, nil, "git", "-C", repo, "-c", "user.name=fixture", "-c", "user.email=fixture@invalid", "commit", "-qm", "baseline")
	}
	cliOutput(t, 0, nil, f.cx, "project", "init", "mixed", "--repo", source, sibling)
	realGit, err := exec.LookPath("git")
	if err != nil {
		t.Fatal(err)
	}
	shim := filepath.Join(t.TempDir(), "git")
	// The second write-tree is the last member of the first sample.
	// Git has already received every captured blob and mode at this point.
	script := `#!/bin/sh
set -eu
for arg do
    if [ "$arg" = write-tree ]; then
        "$FREEZE_TEST_GIT" "$@"
        count=0
        if [ -f "$FREEZE_TEST_COUNT" ]; then read -r count < "$FREEZE_TEST_COUNT"; fi
        count=$((count+1))
        printf '%s\n' "$count" > "$FREEZE_TEST_COUNT"
        if [ "$count" = 2 ]; then
            printf 'confidential fixture payload\n' > "$FREEZE_TEST_ALPHA/content"
            chmod u+x "$FREEZE_TEST_ALPHA/mode"
            rm "$FREEZE_TEST_ALPHA/removed"
            printf 'added\n' > "$FREEZE_TEST_ALPHA/added"
            for n in 0 1 2 3 4 5 6 7 8 9; do
                printf 'extra\n' > "$FREEZE_TEST_ALPHA/z$n"
            done
            "$FREEZE_TEST_GIT" -C "$FREEZE_TEST_OMEGA" -c user.name=fixture -c user.email=fixture@invalid commit --allow-empty -qm 'head only'
        fi
        exit
    fi
done
exec "$FREEZE_TEST_GIT" "$@"
`
	if err := os.WriteFile(shim, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("FREEZE_TEST_GIT", realGit)
	t.Setenv("FREEZE_TEST_COUNT", filepath.Join(f.home, "sample-count"))
	t.Setenv("FREEZE_TEST_ALPHA", source)
	t.Setenv("FREEZE_TEST_OMEGA", sibling)
	t.Setenv("PATH", filepath.Dir(shim)+string(os.PathListSeparator)+os.Getenv("PATH"))
	args := []string{"snapshot", source, "--project", "mixed", "--json"}
	stdout, diag := cliStreams(t, 2, nil, f.cx, args...)
	if len(stdout) != 0 || strings.Contains(diag, "confidential fixture payload") || strings.Contains(diag, `"z9"`) {
		t.Fatalf("unstable snapshot output = %q / %q", stdout, diag)
	}
	for _, want := range []string{
		"inputs changed while freezing",
		`"alpha": added "added", modified "content", mode changed "mode", deleted "removed", added "z0", added "z1", added "z2", added "z3", … 6 more changed files`,
		`"omega": source HEAD changed`,
		"Retry when the inputs are stable.",
	} {
		if !strings.Contains(diag, want) {
			t.Fatalf("unstable snapshot diagnostic lacks %q: %s", want, diag)
		}
	}
	manifests, readErr := os.ReadDir(filepath.Join(store, "manifests"))
	if readErr != nil && !os.IsNotExist(readErr) {
		t.Fatal(readErr)
	}
	if readErr == nil && len(manifests) != 0 {
		t.Fatalf("unstable sample published manifests: %v", manifests)
	}
	out := cliOutput(t, 0, nil, f.cx, args...)
	var report snapshotReport
	if err := json.Unmarshal(out, &report); err != nil || !snapHex(string(report.Snapshot), 64) || len(report.Repositories) != 2 {
		t.Fatalf("retry returned %q (%v)", out, err)
	}
	head := strings.TrimSpace(string(cliOutput(t, 0, nil, "git", "-C", sibling, "rev-parse", "HEAD")))
	omega := report.Repositories[1]
	if omega.Path != "omega" || omega.SourceHead == nil || *omega.SourceHead != head {
		t.Fatalf("retry did not capture current sibling HEAD: %+v", omega)
	}
}

func TestFreezeChangeDiagnosticMetadataAndMissingObjects(t *testing.T) {
	const oldOID = "1111111111111111111111111111111111111111"
	const newOID = "2222222222222222222222222222222222222222"
	before := Manifest{Main: "main", Repositories: []SnapshotRepo{
		{Path: "removed", OID: oldOID},
		{Path: "main", OID: oldOID, History: true},
	}}
	after := Manifest{Main: "main", Workspace: &SnapshotWorkspace{Text: "private workspace metadata"}, Repositories: []SnapshotRepo{
		{Path: "main", OID: newOID, Include: []string{"private local include"}},
		{Path: "added", OID: oldOID},
	}}
	msg := describeFreezeChange(t.Context(), t.TempDir(), before, after).Error()
	if want := "workspace metadata changed\n  \"added\": repository added\n  \"main\": history metadata changed, included paths changed, frozen commit changed (file differences unavailable)\n  \"removed\": repository removed"; !strings.Contains(msg, want) {
		t.Fatalf("metadata diagnostic = %q, want %q", msg, want)
	}
	if strings.Contains(msg, "private") || strings.Contains(msg, newOID) || strings.Contains(msg, oldOID) {
		t.Fatalf("metadata diagnostic exposed object or workspace data: %q", msg)
	}
}

func TestFreezeIndexDiagnostics(t *testing.T) {
	for _, tc := range []struct {
		stage, mode, want, advice string
	}{
		{"1", "100644", "unresolved merge", "git merge --abort"},
		{"0", "160000", "submodule", "another worktree"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			ctx := snapTestCtx(t)
			repo := t.TempDir()
			resolvedRepo, err := filepath.EvalSymlinks(repo)
			if err != nil {
				t.Fatal(err)
			}
			git := snapGit{ctx: ctx, dir: repo}
			if _, err = git.get("init", "-q"); err != nil {
				t.Fatal(err)
			}
			oid, err := git.input([]byte("fixture"), "hash-object", "-w", "--stdin")
			if err != nil {
				t.Fatal(err)
			}
			record := tc.mode + " " + strings.TrimSpace(string(oid)) + " " + tc.stage + "\tentry\n"
			if _, err = git.input([]byte(record), "update-index", "--index-info"); err != nil {
				t.Fatal(err)
			}
			_, _, err = Freeze(ctx, repo, FreezeOptions{})
			for _, want := range []string{resolvedRepo, `"entry"`, tc.want, tc.advice} {
				if err == nil || !strings.Contains(err.Error(), want) {
					t.Fatalf("Freeze error = %v, want %q", err, want)
				}
			}
		})
	}
}

func TestSnapshotCLINestedGitDiagnostics(t *testing.T) {
	f := newControllerFixture(t)
	t.Setenv("CX_PROJECT", "")
	root := filepath.Join(f.home, "source")
	first := filepath.Join(root, "a")
	second := filepath.Join(root, "z")
	for _, dir := range []string{first, second} {
		cliOutput(t, 0, nil, "git", "init", "--quiet", dir)
	}
	_, diag := cliStreams(t, 2, nil, f.cx, "snapshot", root)
	if !strings.Contains(diag, `nested Git metadata: "a/.git"`) || strings.Contains(diag, "z/.git") {
		t.Fatalf("snapshot diagnostic: %s", diag)
	}
	cliOutput(t, 0, nil, f.cx, "project", "init", "mixed", "--repo", first, second)
	_, diag = cliStreams(t, 2, nil, f.cx, "snapshot", root, "--project", "mixed")
	for _, want := range []string{"DIR must be a project member repository", first, second} {
		if !strings.Contains(diag, want) {
			t.Fatalf("project snapshot diagnostic is missing %q: %s", want, diag)
		}
	}
}
