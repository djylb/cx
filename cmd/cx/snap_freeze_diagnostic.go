package main

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	freezeChangedMemberLimit = 10
	freezeChangedPathLimit   = 8
)

// Diagnose using the two captured manifests and their already published Git
// objects. Mutable source files and indexes no longer participate.
func describeFreezeChange(ctx context.Context, store string, first, second Manifest) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var detail strings.Builder
	detail.WriteString("inputs changed while freezing")
	if first.Main != second.Main {
		detail.WriteString("\n  main changed from " + freezeDiagnosticPath(first.Main) + " to " + freezeDiagnosticPath(second.Main))
	}
	if !reflect.DeepEqual(first.Workspace, second.Workspace) {
		detail.WriteString("\n  workspace metadata changed")
	}
	if first.Version != second.Version {
		detail.WriteString("\n  manifest version changed")
	}

	type memberChange struct {
		first, second *SnapshotRepo
	}
	members := map[string]memberChange{}
	for i := range first.Repositories {
		repo := &first.Repositories[i]
		members[repo.Path] = memberChange{first: repo}
	}
	for i := range second.Repositories {
		repo := &second.Repositories[i]
		change := members[repo.Path]
		change.second = repo
		members[repo.Path] = change
	}
	paths := make([]string, 0, len(members))
	for path, change := range members {
		if !reflect.DeepEqual(change.first, change.second) {
			paths = append(paths, path)
		}
	}
	slices.Sort(paths)
	for _, path := range paths[:min(len(paths), freezeChangedMemberLimit)] {
		change := members[path]
		detail.WriteString("\n  " + freezeDiagnosticPath(path) + ": ")
		switch {
		case change.first == nil:
			detail.WriteString("repository added")
		case change.second == nil:
			detail.WriteString("repository removed")
		default:
			detail.WriteString(describeFreezeMember(ctx, store, *change.first, *change.second))
		}
	}
	if omitted := len(paths) - freezeChangedMemberLimit; omitted > 0 {
		detail.WriteString("\n  … " + strconv.Itoa(omitted) + " more changed repositories")
	}
	detail.WriteString("\nRetry when the inputs are stable.")
	return errors.New(detail.String())
}

func describeFreezeMember(ctx context.Context, store string, first, second SnapshotRepo) string {
	var changes []string
	if !reflect.DeepEqual(first.Head, second.Head) {
		changes = append(changes, "source HEAD changed")
	} else if first.Base != second.Base {
		changes = append(changes, "frozen base changed")
	}
	if first.RepoID != second.RepoID {
		changes = append(changes, "repository identity changed")
	}
	if first.StoreID != second.StoreID || first.History != second.History || !slices.Equal(first.Shallow, second.Shallow) {
		changes = append(changes, "history metadata changed")
	}
	if !slices.Equal(first.Include, second.Include) {
		changes = append(changes, "included paths changed")
	}
	if first.OID != second.OID {
		files, err := freezeChangedPaths(ctx, store, first, second)
		switch {
		case err != nil:
			changes = append(changes, "frozen commit changed (file differences unavailable)")
		case files != "":
			changes = append(changes, files)
		case len(changes) == 0:
			changes = append(changes, "frozen commit changed with matching files")
		}
	}
	if len(changes) == 0 {
		return "repository metadata changed"
	}
	return strings.Join(changes, ", ")
}

func freezeChangedPaths(ctx context.Context, store string, first, second SnapshotRepo) (string, error) {
	if len(first.OID) != len(second.OID) {
		return "", errors.New("different Git object formats")
	}
	g := snapGit{ctx: ctx, dir: second.bare(store)}
	if old := first.bare(store); old != g.dir {
		g.env = []string{"GIT_ALTERNATE_OBJECT_DIRECTORIES=" + filepath.Join(old, "objects")}
	}
	changes, err := frozenTreeChanges(g, first.OID, second.OID, nil)
	if err != nil {
		return "", err
	}
	slices.SortFunc(changes, func(a, b frozenTreeChange) int { return strings.Compare(a.path, b.path) })
	lines := make([]string, 0, freezeChangedPathLimit+1)
	for _, file := range changes[:min(len(changes), freezeChangedPathLimit)] {
		kind := "modified"
		switch file.status {
		case "A":
			kind = "added"
		case "D":
			kind = "deleted"
		default:
			if file.oldMode != file.newMode {
				kind = "mode changed"
				if file.oldOID != file.newOID {
					kind = "content and mode changed"
				}
			}
		}
		lines = append(lines, kind+" "+freezeDiagnosticPath(file.path))
	}
	if omitted := len(changes) - freezeChangedPathLimit; omitted > 0 {
		lines = append(lines, fmt.Sprintf("… %d more changed files", omitted))
	}
	return strings.Join(lines, ", "), nil
}

func freezeDiagnosticPath(path string) string {
	const pathLimit = 160
	if len(path) > pathLimit {
		return fmt.Sprintf("%q…", path[:pathLimit])
	}
	return fmt.Sprintf("%q", path)
}
