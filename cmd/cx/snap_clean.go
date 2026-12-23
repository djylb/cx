package main

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

func (r SnapshotRepo) sourceStatus(source snapGit) (string, error) {
	status, err := source.get(r.excludeIncludes([]string{"status", "--porcelain", "-z", "--no-renames", "--untracked-files=all", "--", "."})...)
	entries := snapList(status)
	if err != nil || !slices.ContainsFunc(entries, func(s string) bool { return strings.HasPrefix(s, " M ") }) {
		return status, err
	}
	// Porcelain may report an unstaged modification from stat data alone,
	// e.g. a CRLF file whose normalized blob still matches the index.
	changed, err := source.get(r.excludeIncludes([]string{"-c", "diff.autoRefreshIndex=true", "diff", "--no-renames", "--no-ext-diff", "--no-textconv", "--name-only", "-z", "--", "."})...)
	if err != nil {
		return "", err
	}
	names := make(map[string]bool)
	for _, name := range snapList(changed) {
		names[name] = true
	}
	var result strings.Builder
	for _, entry := range entries {
		if name, onlyWorktree := strings.CutPrefix(entry, " M "); !onlyWorktree || names[name] {
			result.WriteString(entry)
			result.WriteByte(0)
		}
	}
	return result.String(), nil
}

type frozenTreeChange struct {
	path, status     string
	oldMode, newMode string
	oldOID, newOID   string
}

func frozenTreeChanges(g snapGit, oldOID, newOID string, pathspecs []string) ([]frozenTreeChange, error) {
	args := []string{"diff-tree", "--no-commit-id", "-r", "--no-renames", "--raw", "--no-abbrev",
		"--no-ext-diff", "--no-textconv", "--no-relative", "-z", oldOID, newOID, "--"}
	raw, err := g.get(append(args, pathspecs...)...)
	if err != nil {
		return nil, err
	}
	entries := snapList(raw)
	if len(entries)%2 != 0 {
		return nil, errors.New("invalid frozen tree diff")
	}
	changes := make([]frozenTreeChange, 0, len(entries)/2)
	for i := 0; i < len(entries); i += 2 {
		meta, name := strings.Fields(entries[i]), entries[i+1]
		if len(meta) != 5 || name == "" {
			return nil, errors.New("invalid frozen diff entry")
		}
		changes = append(changes, frozenTreeChange{path: name, status: meta[4], oldMode: strings.TrimPrefix(meta[0], ":"),
			newMode: meta[1], oldOID: meta[2], newOID: meta[3]})
	}
	return changes, nil
}

// Return a differing path and all additions relative to the frozen Git base.
// Frozen blobs preserve worktree bytes, including CRLF and encodings.
// A temporary base index supplies the original attributes even after HEAD moves.
func (r SnapshotRepo) frozenChange(source snapGit) (string, []string, error) {
	if r.Base == "" {
		return "", nil, nil
	}
	store, err := snapStore()
	if err != nil {
		return "", nil, err
	}
	mirror := snapGit{ctx: source.ctx, dir: r.bare(store)}
	changes, err := frozenTreeChanges(mirror, r.Base, r.OID, r.excludeIncludes(nil))
	if err != nil || len(changes) == 0 {
		return "", nil, err
	}
	var added []string
	for _, change := range changes {
		if change.oldMode == "000000" {
			added = append(added, change.path)
		}
	}
	if len(added) > 0 {
		return added[0], added, nil
	}
	first, err := r.normalizedChange(source, mirror, changes)
	return first, nil, err
}

func (r SnapshotRepo) normalizedChange(source, mirror snapGit, changes []frozenTreeChange) (string, error) {
	var paths bytes.Buffer
	for _, change := range changes {
		// Git can normalize a regular worktree file, including a symlink
		// placeholder. Deletions and changed links are conclusive.
		if change.newMode != "100644" && change.newMode != "100755" {
			return change.path, nil
		}
		paths.WriteString(change.path)
		paths.WriteByte(0)
	}

	tmp, err := os.MkdirTemp("", "cx-clean-base-")
	if err != nil {
		return "", err
	}
	defer removeTreeBestEffort(tmp)
	work := filepath.Join(tmp, "work")
	if err = os.Mkdir(work, 0700); err != nil {
		return "", err
	}
	rawDir := filepath.Join(tmp, "raw.git")
	if err = initSnapshotBare(source, r, rawDir); err != nil {
		return "", err
	}
	if err = snapImmutable(filepath.Join(rawDir, "info", "attributes"), []byte(snapshotCheckoutAttributes)); err != nil {
		return "", err
	}
	check := snapGit{ctx: source.ctx, dir: work, env: []string{
		"GIT_WORK_TREE=" + work, "GIT_INDEX_FILE=" + filepath.Join(tmp, "index"),
		"GIT_OBJECT_DIRECTORY=" + filepath.Join(mirror.dir, "objects"),
	}}
	// Extract only the changed regular files, in their frozen byte representation.
	if _, err = check.get("--git-dir="+rawDir, "read-tree", r.OID); err != nil {
		return "", err
	}
	if _, err = check.input(paths.Bytes(), "--git-dir="+rawDir, "checkout-index", "--stdin", "-z"); err != nil {
		return "", err
	}
	gitDir, err := source.get("rev-parse", "--absolute-git-dir")
	if err != nil {
		return "", err
	}
	check.env = append(check.env, "GIT_DIR="+gitDir)
	if _, err = check.get("read-tree", r.Base); err != nil {
		return "", err
	}
	if err = checkSnapshotFilters(check, paths.Bytes()); err != nil {
		return "", err
	}
	// Every real deletion was handled above. Any missing worktree files here
	// were omitted from checkout-index because their raw entries already matched.
	changed, err := check.get("-c", "diff.autoRefreshIndex=true", "diff", "--diff-filter=d", "--name-only", "-z", "--no-ext-diff", "--no-textconv", "--no-renames", "--")
	first, _, _ := strings.Cut(changed, "\x00")
	return first, err
}
