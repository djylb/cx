package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
)

func collectWorktreePatch(ctx context.Context, h endpoint, id string, s status, o ctlOptions) error {
	ctx, cancel := context.WithTimeout(ctx, collectLimit)
	defer cancel()
	var summary bytes.Buffer
	var out io.Writer = &summary
	if o.full {
		out = os.Stdout
	}
	code, err := h.callIdleTo(ctx, out, "collect retained worktree", "worktree-patch", id, s.RunID, strconv.FormatUint(s.Generation, 10), s.Turn, o.repo, strconv.FormatBool(o.full))
	if err != nil {
		return err
	}
	if code != 0 {
		return ctlExit(code)
	}
	if o.full {
		return nil
	}
	return preview(summary.Bytes(), o)
}

func nodeWorktreePatch(ctx context.Context, args []string) error {
	if len(args) != 6 {
		return errors.New("invalid worktree patch arguments")
	}
	id, run, turn, repo := args[0], args[1], args[3], args[4]
	generation, err := strconv.ParseUint(args[2], 10, 64)
	if err != nil {
		return err
	}
	full, err := strconv.ParseBool(args[5])
	if err != nil {
		return err
	}
	root, err := stateRoot()
	if err != nil {
		return err
	}
	dir, err := jobDir(root, id)
	if err != nil {
		return err
	}
	// Close, restart and registration replacement must not change the checkout
	// between verifying the interrupted turn and collecting its changes.
	lock, err := jobOperationLock(ctx, root, id)
	if err != nil {
		return err
	}
	defer closeBestEffort(lock)
	s, _, err := loadJobStatus(dir)
	if err != nil {
		return err
	}
	if s.RunID != run || s.Generation != generation || s.Turn != turn || interruptedTurn(s) == 0 {
		return resultUnavailable("job changed before collecting the interrupted turn's worktree")
	}
	work, err := workDir(dir, s)
	if err != nil {
		return err
	}
	if _, err = os.Stat(filepath.Join(work, "work", "tree")); os.IsNotExist(err) {
		// Close can retain the initial working diff in turn-0 after removing
		// the checkout. Positive turn numbers are reserved for finished turns.
		if s.Finished == 0 {
			archive := filepath.Join(work, "result", "turn-0")
			var initial turnResult
			if err = readJSON(filepath.Join(archive, "result.json"), &initial); err == nil {
				if err = validateResultTurn(archive, observedResult{Number: 0}); err != nil {
					return err
				}
				return writeWorktreePatch(ctx, archive, initial.Baseline.FromTurn, initial.Repositories, repo, full)
			}
			if !os.IsNotExist(err) {
				return err
			}
		}
		return resultUnavailable("no retained snapshot worktree for this job")
	} else if err != nil {
		return err
	}
	baseline, err := readJobBaseline(work)
	if err != nil {
		return err
	}
	result, err := Collect(ctx, work)
	if err != nil {
		return err
	}
	defer removeTreeBestEffort(result.Dir)
	patches := make([]turnPatch, 0, len(result.Repositories))
	for _, patch := range result.Repositories {
		patches = append(patches, turnPatch{SnapshotPatch: patch})
	}
	return writeWorktreePatch(ctx, result.Dir, baseline.FromTurn, patches, repo, full)
}

func writeWorktreePatch(ctx context.Context, dir string, fromTurn int64, patches []turnPatch, repo string, full bool) error {
	filter := patchRepoFilter{repo: repo}
	var rows []selectedPatch
	for _, patch := range patches {
		if filter.matches(patch.Path, patch.RepoID) {
			rows = append(rows, selectedPatch{turnPatch: patch, dir: dir, since: max(1, fromTurn)})
		}
	}
	rows, err := filter.selected(rows)
	if err != nil {
		return err
	}
	return writePatches(ctx, os.Stdout, rows, ctlOptions{full: full})
}
