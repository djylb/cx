package main

import (
	"cmp"
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// Every snapshot adds a pack that repeats most of the previous one. Merging
// the smallest packs removes the repetition. One batch takes a few seconds,
// so a submission can do it while it holds the mirror lock.
const (
	snapshotPackLimit      = 50        // merge once a mirror has this many packs
	snapshotPackBatch      = 64        // packs merged at once
	snapshotPackBatchBytes = 768 << 20 // input size of one merge
	snapshotPackMinimum    = 10        // fewer packs are not worth a merge
	snapshotPackTimeout    = 2 * time.Minute
)

// mergeSnapshotPacks replaces one batch of small packs with a single pack that
// holds the same objects, and reports whether it did. Objects are not dropped,
// reachable or not. The caller holds the mirror lock.
func mergeSnapshotPacks(ctx context.Context, bare string) (bool, error) {
	dir := filepath.Join(bare, "objects", "pack")
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	type pack struct {
		name string
		size int64
	}
	var packs []pack
	names := map[string]bool{}
	for _, entry := range entries {
		names[entry.Name()] = true
	}
	for _, entry := range entries {
		name, isPack := strings.CutSuffix(entry.Name(), ".pack")
		if !isPack || !names[name+".idx"] || names[name+".keep"] || names[name+".mtimes"] || names[name+".promisor"] {
			continue
		}
		info, infoErr := entry.Info()
		if infoErr != nil {
			return false, infoErr
		}
		packs = append(packs, pack{name, info.Size()})
	}
	if len(packs) < snapshotPackLimit {
		return false, nil
	}
	slices.SortFunc(packs, func(a, b pack) int { return cmp.Or(cmp.Compare(a.size, b.size), strings.Compare(a.name, b.name)) })
	var input strings.Builder
	var batch []string
	var total int64
	for _, p := range packs {
		if total += p.size; len(batch) == snapshotPackBatch || total > snapshotPackBatchBytes {
			break
		}
		batch = append(batch, p.name)
		input.WriteString(p.name + ".pack\n")
	}
	if len(batch) < snapshotPackMinimum {
		return false, nil
	}
	ctx, cancel := context.WithTimeout(ctx, snapshotPackTimeout)
	defer cancel()
	g := snapGit{ctx: ctx, dir: bare}
	out, err := g.input([]byte(input.String()), "-c", "pack.threads=4", "pack-objects", "--stdin-packs", "--quiet", filepath.Join(dir, "pack"))
	if err != nil {
		return false, err
	}
	merged := "pack-" + strings.TrimSpace(string(out))
	// The new pack must be durable before the old copies go.
	for _, ext := range []string{".pack", ".idx"} {
		if err = syncSnapshotFile(filepath.Join(dir, merged+ext), syncJobFile); err != nil {
			return false, err
		}
	}
	if err = syncJobDir(dir); err != nil {
		return false, err
	}
	var errs error
	for _, name := range batch {
		if name == merged {
			continue
		}
		// Without its index Git ignores a pack. A reader that already opened
		// the old pack keeps it; any other finds the objects in the new one.
		for _, ext := range []string{".idx", ".rev", ".bitmap", ".pack"} {
			if removeErr := os.Remove(filepath.Join(dir, name+ext)); removeErr != nil && !os.IsNotExist(removeErr) {
				errs = errors.Join(errs, removeErr)
			}
		}
	}
	return errs == nil, errs
}
