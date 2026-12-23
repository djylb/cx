package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

type snapshotProvenance struct {
	Snapshot     SnapshotID                     `json:"snapshot"`
	Main         string                         `json:"main"`
	Repositories []snapshotRepositoryProvenance `json:"repositories"`
}

// This is the controller report's subset that needs only the manifest and
// frozen objects. It contains no controller worktree paths or live status.
type snapshotRepositoryProvenance struct {
	Path       string  `json:"path"`
	SourceHead *string `json:"source_head"`
	FrozenOID  string  `json:"frozen_oid"`
	FrozenTree string  `json:"frozen_tree"`
	History    string  `json:"history"`
	Readonly   bool    `json:"readonly,omitempty"`
}

func (r SnapshotRepo) provenance(ctx context.Context, store string) (snapshotRepositoryProvenance, error) {
	g := snapGit{ctx: ctx, dir: r.bare(store)}
	tree, err := r.frozenTree(g)
	if err != nil {
		return snapshotRepositoryProvenance{}, err
	}
	history := "none"
	if len(r.Shallow) > 0 {
		history = "limited"
	} else if r.History {
		history = "full"
	}
	return snapshotRepositoryProvenance{Path: r.Path, SourceHead: r.Head, FrozenOID: r.OID, FrozenTree: tree, History: history, Readonly: r.Readonly}, nil
}

func (r SnapshotRepo) frozenTree(g snapGit) (string, error) {
	return g.get("rev-parse", r.OID+"^{tree}")
}

const snapshotProvenanceFilename = "snapshot-provenance.json"
const snapshotProvenanceHint = "Read %q to verify the active snapshot %s and each repository's frozen tree, source HEAD, and available history. Git HEAD in the checkout can be a synthetic commit."

func snapshotProvenancePath(work string, id SnapshotID) string {
	return filepath.Join(work, "input", string(id), snapshotProvenanceFilename)
}

func (r *runner) prepareSnapshotProvenance(work string) {
	if r.c.ForkThread != "" {
		work = "" // Resolve the workspace owned by the source job.
	} else if _, err := os.Stat(filepath.Join(work, "input", "manifest.json")); errors.Is(err, os.ErrNotExist) {
		return
	}
	r.scheduleSnapshotProvenance(work)
	r.updateSnapshotProvenance()
}

func (r *runner) scheduleSnapshotProvenance(work string) {
	r.provenanceWork = work
	r.provenancePending = true
}

// Refresh completion depends on the installed baseline and its question.
// The derived file can be retried before sending the next turn.
func (r *runner) updateSnapshotProvenance() {
	work := r.provenanceWork
	fork := r.c.ForkThread != ""
	if work == "" && r.provenancePending && fork {
		checkout, err := findSnapshotCheckout(r.root, r.c.Dir)
		if err != nil {
			r.noteProvenanceUnavailable("", err)
			return
		}
		work = checkout.work
		r.provenanceWork = work
		if work == "" {
			r.provenancePending = false
			r.provenanceNote = ""
		}
	}
	if work == "" || !r.provenancePending && !fork {
		return
	}
	if fork {
		// A live fork shares the owner's checkout. Re-read under the
		// installation lock before directing the fork to a baseline.
		lock, err := jobOperationLock(r.baseContext(), r.root, privateWorkspaceID(r.root, work))
		if err != nil {
			r.noteProvenanceUnavailable("", err)
			return
		}
		defer closeBestEffort(lock)
	}
	id, err := r.publishSnapshotProvenance(work)
	if err != nil {
		r.noteProvenanceUnavailable(id, err)
		return
	}
	r.provenancePending = false
}

func (r *runner) noteProvenanceUnavailable(id SnapshotID, err error) {
	note := "Snapshot provenance is temporarily unavailable."
	if id != "" {
		note = fmt.Sprintf("Provenance for the active snapshot %s is temporarily unavailable. Earlier files describe their own baselines.", id)
	}
	if r.provenanceNote != note {
		diagnosticf("cx: snapshot provenance: %v\n", err)
	}
	r.provenanceNote = note
	// The next successful update must replace the unavailable note with
	// the current pointer, even if the active snapshot ID is unchanged.
	r.provenanceSnapshot = ""
}

// Publish the active checkout's projection under its snapshot ID so earlier
// turns retain valid references and concurrent runs can publish the same bytes.
func (r *runner) publishSnapshotProvenance(work string) (SnapshotID, error) {
	m, err := readCheckoutManifest(work)
	if err != nil {
		return "", err
	}
	canonical, err := snapJSON(m)
	if err != nil {
		return "", err
	}
	id := SnapshotID(snapSum(canonical))
	if id == r.provenanceSnapshot {
		return id, nil
	}
	store, err := snapStore()
	if err != nil {
		return id, err
	}
	view := snapshotProvenance{Snapshot: id, Main: m.Main}
	for _, repo := range m.Repositories {
		row, repoErr := repo.provenance(r.baseContext(), store)
		if repoErr != nil {
			return id, fmt.Errorf("snapshot provenance for %s: %w", repo.Path, repoErr)
		}
		view.Repositories = append(view.Repositories, row)
	}
	data, err := json.MarshalIndent(view, "", "  ")
	if err != nil {
		return id, err
	}
	file := snapshotProvenancePath(work, id)
	if err := publishImmutable(file, append(data, '\n'), work); err != nil {
		return id, err
	}
	r.provenanceSnapshot = id
	r.provenanceNote = fmt.Sprintf(snapshotProvenanceHint, filepath.ToSlash(file), id)
	return id, nil
}
