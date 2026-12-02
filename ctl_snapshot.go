package main

import (
	"context"
	"fmt"
	"path/filepath"
)

type snapshotReport struct {
	Snapshot     SnapshotID               `json:"snapshot"`
	Main         string                   `json:"main"`
	Repositories []snapshotRepositoryInfo `json:"repositories"`
}

type snapshotRepositoryInfo struct {
	Path        string   `json:"path"`
	Source      string   `json:"source"`
	SourceHead  *string  `json:"source_head"`
	FrozenOID   string   `json:"frozen_oid"`
	SourceDirty *bool    `json:"source_dirty"`
	FrozenDirty *bool    `json:"frozen_dirty"`
	Include     []string `json:"include,omitempty"`
	History     string   `json:"history"`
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
	for _, r := range m.Repositories {
		source := snapGit{ctx: ctx, dir: filepath.Join(root, filepath.FromSlash(r.Path))}
		row, describeErr := describeSnapshotRepository(source, r)
		if describeErr != nil {
			return snapshotReport{}, fmt.Errorf("snapshot repository %s: %w", r.Path, describeErr)
		}
		report.Repositories = append(report.Repositories, row)
	}
	return report, nil
}

func describeSnapshotRepository(source snapGit, r SnapshotRepo) (snapshotRepositoryInfo, error) {
	row := snapshotRepositoryInfo{
		Path: r.Path, Source: source.dir, SourceHead: r.Head, FrozenOID: r.OID,
		Include: r.Include, History: "none", Shallow: r.Shallow,
	}
	if len(r.Shallow) != 0 {
		row.History = "limited"
	} else if r.History {
		row.History = "full"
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
		change, err := r.frozenChange(source)
		if err != nil {
			return row, err
		}
		dirty := change != ""
		row.FrozenDirty = &dirty
	}
	return row, nil
}
