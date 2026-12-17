package main

import (
	"context"
	"fmt"
	"path/filepath"
)

type snapshotReport struct {
	Transfer     *snapshotTransfer        `json:"snapshot_transfer,omitempty"`
	Snapshot     SnapshotID               `json:"snapshot"`
	Main         string                   `json:"main"`
	Repositories []snapshotRepositoryInfo `json:"repositories"`
}

type snapshotRepositoryInfo struct {
	snapshotRepositoryProvenance
	Source      string   `json:"source"`
	SourceDirty *bool    `json:"source_dirty"`
	FrozenDirty *bool    `json:"frozen_dirty"`
	Include     []string `json:"include,omitempty"`
	Shallow     []string `json:"shallow,omitempty"`
}

func describeSnapshot(ctx context.Context, id SnapshotID, src string) (snapshotReport, error) {
	m, err := loadSnapshot(id)
	if err != nil {
		return snapshotReport{}, err
	}
	src, err = filepath.Abs(src)
	if err != nil {
		return snapshotReport{}, err
	}
	root, err := m.sourceRoot(ctx, src)
	if err != nil {
		return snapshotReport{}, err
	}
	report := snapshotReport{Snapshot: id, Main: m.Main}
	store, err := snapStore()
	if err != nil {
		return snapshotReport{}, err
	}
	for _, r := range m.Repositories {
		source := snapGit{ctx: ctx, dir: filepath.Join(root, filepath.FromSlash(r.Path))}
		row, describeErr := describeSnapshotRepository(source, store, r)
		if describeErr != nil {
			return snapshotReport{}, fmt.Errorf("snapshot repository %s: %w", r.Path, describeErr)
		}
		report.Repositories = append(report.Repositories, row)
	}
	return report, nil
}

func describeSnapshotRepository(source snapGit, store string, r SnapshotRepo) (snapshotRepositoryInfo, error) {
	provenance, err := r.provenance(source.ctx, store)
	if err != nil {
		return snapshotRepositoryInfo{}, err
	}
	row := snapshotRepositoryInfo{
		snapshotRepositoryProvenance: provenance,
		Source:                       source.dir, Include: r.Include, Shallow: r.Shallow,
	}
	// Use ordinary Git status and compare the entire frozen tree.
	r.Include = nil
	if r.Head != nil {
		status, err := r.sourceStatus(source)
		if err != nil {
			return row, err
		}
		dirty := status != ""
		row.SourceDirty = &dirty
	}
	if r.Base != "" {
		change, _, err := r.frozenChange(source)
		if err != nil {
			return row, err
		}
		dirty := change != ""
		row.FrozenDirty = &dirty
	}
	return row, nil
}
