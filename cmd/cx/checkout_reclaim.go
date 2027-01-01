package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/djylb/timeshim"
)

const (
	// A command job cannot be resumed, so after this time only its sealed
	// result matters and its private checkout is released without a close.
	commandCheckoutAge = 24 * time.Hour
	// How often a node looks for such checkouts, and for how long at a time.
	// A pass that runs out of time continues with the next maintenance.
	checkoutReclaimInterval = time.Hour
	checkoutReclaimBudget   = 5 * time.Minute
	// Jobs whose workspaces share one scan for other users.
	checkoutReclaimBatch = 16
)

type checkoutReclaimStamp struct {
	Finished time.Time `json:"finished"`
}

type endedCheckout struct{ id, dir string }

func reclaimCommandCheckouts(ctx context.Context, root string) error {
	path, err := cacheLockPath(root, ".checkouts")
	if err != nil {
		return err
	}
	guard, err := lockPath(path, os.O_CREATE)
	if err != nil || guard == nil {
		return err // Another worker is doing this.
	}
	defer closeBestEffort(guard)
	clock := timeshim.Or(contextClock(ctx))
	started := clock.Now()
	var stamp checkoutReclaimStamp
	stampPath := path + ".json"
	if err = readJSON(stampPath, &stamp); err != nil && !os.IsNotExist(err) {
		return err
	}
	if age := started.Sub(stamp.Finished); age >= 0 && age < checkoutReclaimInterval {
		return nil
	}
	finished, err := releaseEndedCommands(ctx, root, started)
	if !finished {
		return err
	}
	return errors.Join(err, writeJSON(stampPath, checkoutReclaimStamp{clock.Now()}))
}

// releaseEndedCommands reports whether it got through every checkout that was due at started.
func releaseEndedCommands(ctx context.Context, root string, started time.Time) (bool, error) {
	clock := timeshim.Or(contextClock(ctx))
	before := started.Add(-commandCheckoutAge)
	ended, err := endedCommandCheckouts(ctx, root, before)
	if err != nil {
		return false, err
	}
	var failures int
	var first error
	for len(ended) > 0 {
		if err = ctx.Err(); err != nil {
			return false, err
		}
		if clock.Now().Sub(started) > checkoutReclaimBudget {
			return false, first
		}
		batch := ended[:min(len(ended), checkoutReclaimBatch)]
		ended = ended[len(batch):]
		n, batchErr := releaseCommandCheckouts(ctx, root, batch, before)
		if failures += n; first == nil {
			first = batchErr
		}
	}
	if first != nil {
		first = fmt.Errorf("release checkouts of ended command jobs (%d failed): %w", failures, first)
	}
	return true, first
}

// expiredCommand reports whether a command job ended before the given time.
func expiredCommand(s status, before time.Time) bool {
	return s.final && s.Engine == "cmd" && !s.LastEvent.IsZero() && s.LastEvent.Before(before)
}

func endedCommandCheckouts(ctx context.Context, root string, before time.Time) ([]endedCheckout, error) {
	var ended []endedCheckout
	err := walkJobDirs(ctx, filepath.Join(root, ".work"), nil, func(work, project, job string) (bool, bool, error) {
		if _, err := os.Stat(filepath.Join(work, "work")); err != nil {
			return false, false, nil //nolint:nilerr // Nothing left to release here.
		}
		id := job
		if project != "" {
			id = project + "/" + job
		}
		dir, err := jobDir(root, id)
		if err != nil {
			return false, false, nil //nolint:nilerr // Not a job's workspace.
		}
		s, _, err := loadJobStatus(dir)
		if err != nil {
			return false, false, nil //nolint:nilerr // A project, or a job without a record.
		}
		if expiredCommand(s, before) {
			ended = append(ended, endedCheckout{id, dir})
		}
		return true, false, nil
	})
	return ended, err
}

// releaseCommandCheckouts returns how many checkouts it failed to release and the first error.
func releaseCommandCheckouts(ctx context.Context, root string, batch []endedCheckout, before time.Time) (failures int, first error) {
	failed := func(id string, err error) {
		if failures++; first == nil {
			first = fmt.Errorf("%s: %w", id, err)
		}
	}
	type heldCheckout struct {
		endedCheckout
		lock *os.File
	}
	held := make(map[string]heldCheckout, len(batch))
	works := make([]string, 0, len(batch))
	defer func() {
		for _, job := range held {
			closeBestEffort(job.lock)
		}
	}()
	for _, job := range batch {
		lock, err := tryJobOperationLock(root, job.id)
		if err != nil {
			failed(job.id, err)
			continue
		}
		if lock == nil {
			continue // In use; the next pass looks again.
		}
		// Each workspace lock stays until its checkout is gone: no job can
		// start there after the scan below.
		work := filepath.Join(root, ".work", filepath.FromSlash(job.id))
		held[work] = heldCheckout{job, lock}
		works = append(works, work)
	}
	users, err := workspaceUsers(ctx, root, "", works...)
	if err != nil {
		failed("workspace users", err)
		return failures, first
	}
	for _, work := range works {
		job := held[work]
		if users[work] == "" {
			if err = releaseCommandCheckout(ctx, root, work, job.endedCheckout, before); err != nil && !errors.Is(err, errJobReplaced) {
				failed(job.id, err)
			}
		}
		closeBestEffort(job.lock)
		delete(held, work)
		if ctx.Err() != nil {
			break
		}
	}
	return failures, first
}

func releaseCommandCheckout(ctx context.Context, root, work string, job endedCheckout, before time.Time) error {
	var c config
	if err := readJobConfig(job.dir, &c); err != nil {
		return err
	}
	r, release, err := lockTerminalJob(ctx, root, job.dir, c.Dir, func(s status, _ stateCursor) error {
		if !expiredCommand(s, before) {
			return errJobReplaced
		}
		return nil
	})
	if err != nil || r == nil {
		return err
	}
	defer release()
	sealed, err := r.sealPrivateWorkspace()
	if err != nil || sealed != work {
		return err
	}
	return releaseSnapshotWorktrees(ctx, work)
}
