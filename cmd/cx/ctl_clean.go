package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// The lock lives outside the directories removed by clean so it also
// serializes the next submission for the same job ID.
func jobOperationLock(ctx context.Context, root, id string) (*os.File, error) {
	path, err := jobOperationLockPath(root, id)
	if err != nil {
		return nil, err
	}
	return lockUntil(ctx, path)
}

// tryJobOperationLock returns nil if another operation holds the lock.
func tryJobOperationLock(root, id string) (*os.File, error) {
	path, err := jobOperationLockPath(root, id)
	if err != nil {
		return nil, err
	}
	return lockPath(path, os.O_CREATE)
}

func jobOperationLockPath(root, id string) (string, error) {
	p, e := jobDir(filepath.Join(root, ".job-locks"), id)
	if e != nil {
		return "", e
	}
	return p + ".lock", os.MkdirAll(filepath.Dir(p), 0700)
}

type workspaceBinding struct {
	path string
	key  string
	ids  []string
}

func bindWorkspace(root, cwd string) (workspaceBinding, error) {
	if cwd == "" {
		return workspaceBinding{}, nil
	}
	path, err := filepath.Abs(cwd)
	if err != nil {
		return workspaceBinding{}, err
	}
	path, err = filepath.EvalSymlinks(path)
	if err != nil {
		return workspaceBinding{}, err
	}
	info, err := os.Stat(path)
	if err != nil {
		return workspaceBinding{}, err
	}
	if !info.IsDir() {
		return workspaceBinding{}, fmt.Errorf("working directory is not a directory: %s", path)
	}
	bound := workspaceBinding{path: path}
	base, err := filepath.EvalSymlinks(filepath.Join(root, ".work"))
	if os.IsNotExist(err) {
		return bound, nil
	}
	if err != nil {
		return workspaceBinding{}, err
	}
	rel, err := filepath.Rel(base, path)
	if err != nil || !filepath.IsLocal(rel) {
		return bound, nil
	}
	if rel == "." {
		return workspaceBinding{}, errors.New("working directory cannot be the workspace container")
	}
	// A workspace is addressed by a flat ID or by project/job. A nested
	// path can have both prefixes, so lock them in the usual ID order.
	parts := strings.Split(filepath.ToSlash(rel), "/")
	for n := 1; n <= min(2, len(parts)); n++ {
		id := strings.Join(parts[:n], "/")
		if _, pathErr := jobDir(base, id); pathErr == nil {
			bound.ids = append(bound.ids, id)
		}
	}
	bound.key, err = jobDirectoryKey(path)
	return bound, err
}

func (b workspaceBinding) lock(ctx context.Context, root string, jobs ...string) (func(), error) {
	ids := append(slices.Clone(b.ids), jobs...)
	slices.Sort(ids)
	var locks []*os.File
	unlock := func() {
		for _, lock := range slices.Backward(locks) {
			closeBestEffort(lock)
		}
		locks = nil
	}
	for _, id := range slices.Compact(ids) {
		f, err := jobOperationLock(ctx, root, id)
		if err != nil {
			unlock()
			return nil, err
		}
		locks = append(locks, f)
	}
	if b.key != "" {
		if err := (jobIdentity{key: b.key}).checkDir(b.path); err != nil {
			unlock()
			return nil, fmt.Errorf("workspace changed before registration: %w", err)
		}
	}
	return unlock, nil
}

func cleanNodeJob(ctx context.Context, id string) error {
	root, e := stateRoot()
	if e != nil {
		return e
	}
	dir, e := jobDir(root, id)
	if e != nil {
		return e
	}
	lock, e := jobOperationLock(ctx, root, id)
	if e != nil {
		return e
	}
	defer closeBestEffort(lock)
	work, e := jobDir(filepath.Join(root, ".work"), id)
	if e != nil {
		return e
	}
	scripts, e := jobDir(filepath.Join(root, ".scripts"), id)
	if e != nil {
		return e
	}
	if _, e = os.Stat(work); e == nil {
		user, err := workspaceUser(ctx, root, work, id)
		if err != nil {
			return err
		}
		if user != "" {
			return fmt.Errorf("%s is using this workspace", user)
		}
	} else if !os.IsNotExist(e) {
		return e
	}
	if _, e = os.Stat(dir); os.IsNotExist(e) {
		project, job, ok := strings.Cut(id, "/")
		if !ok {
			project, job = "", id
		}
		return errors.Join(reapDetachedJobs(root, project, job), cleanPrivateWork(ctx, work, scripts))
	} else if e != nil {
		return e
	}
	// Explicit working directories belong to the caller. Only remove the
	// reserved job workspace and script directory, never config.Dir.
	if e = run(ctx, []string{"clean", "--job", id}); e != nil {
		return e
	}
	return cleanPrivateWork(ctx, work, scripts)
}

func workspaceUser(ctx context.Context, root, work, id string) (string, error) {
	users, err := workspaceUsers(ctx, root, id, work)
	return users[work], err
}

// workspaceUsers maps each workspace that an active job other than id uses to
// one such job. Checking several workspaces takes one scan of the registry.
func workspaceUsers(ctx context.Context, root, id string, works ...string) (map[string]string, error) {
	resolved := make(map[string]string, len(works))
	for _, work := range works {
		path, err := filepath.EvalSymlinks(work)
		if err != nil {
			return nil, err
		}
		resolved[work] = path
	}
	users := make(map[string]string)
	err := walkJobDirs(ctx, root, nil, func(dir, _, _ string) (bool, bool, error) {
		s, _, statusErr := loadJobStatus(dir)
		if errors.Is(statusErr, os.ErrNotExist) {
			return false, false, nil
		}
		if statusErr != nil {
			return true, false, statusErr
		}
		other := s.Job
		if s.Project != "" {
			other = s.Project + "/" + s.Job
		}
		if other == id || s.final {
			return true, false, nil
		}
		var c config
		if configErr := readJobConfig(dir, &c); configErr != nil {
			return true, false, configErr
		}
		cwd, resolveErr := filepath.EvalSymlinks(c.Dir)
		if resolveErr != nil && !os.IsNotExist(resolveErr) {
			return true, false, resolveErr
		}
		var used []string
		for work, path := range resolved {
			if users[work] == "" && (snapWithin(path, c.Dir) || resolveErr == nil && snapWithin(path, cwd)) {
				used = append(used, work)
			}
		}
		if len(used) == 0 {
			return true, false, nil
		}
		// The workspace operation lock prevents a coordinated restart.
		// This probe cannot acquire the registry while close holds owner.lock.
		free, probeErr := probeJobOwner(dir)
		if os.IsNotExist(probeErr) {
			return false, false, nil
		}
		if probeErr != nil {
			return true, false, probeErr
		}
		if free {
			pending, handoffErr := commandHandoffPending(dir, s)
			if handoffErr != nil || !pending {
				return true, false, handoffErr
			}
		}
		for _, work := range used {
			users[work] = other
		}
		return true, len(users) == len(resolved), nil
	})
	return users, err
}

// Only paths allocated by startNodeJob are eligible for close-time removal.
func privateWorkspaceID(root, work string) string {
	base := filepath.Join(root, ".work")
	rel, err := filepath.Rel(base, work)
	if err != nil {
		return ""
	}
	id := filepath.ToSlash(rel)
	if _, err := jobDir(base, id); err != nil {
		return ""
	}
	return id
}

func (r *runner) reclaimTerminal(ctx context.Context) error {
	return errors.Join(r.reclaim(), r.s.Mux.close(ctx))
}

// sealPrivateWorkspace stores the last result outside the private checkout, so
// that the checkout can go. The path is empty if the job has no such checkout.
func (r *runner) sealPrivateWorkspace() (string, error) {
	work, err := workDir(r.dir, r.s)
	if err != nil {
		return "", err
	}
	if privateWorkspaceID(r.root, work) == "" {
		return "", nil
	}
	if _, err = os.Stat(filepath.Join(work, "input", "manifest.json")); os.IsNotExist(err) {
		return "", nil // Explicit source, whose directory belongs to the caller.
	} else if err != nil {
		return "", err
	}
	if readyResult(r.s) {
		if _, err = sealTurn(r.ctx, r.dir, r.s, r.s.Finished); err != nil {
			return "", err
		}
	}
	return work, nil
}

func (r *runner) releaseClosedWorkspace() (string, error) {
	work, err := r.sealPrivateWorkspace()
	if err != nil || work == "" {
		return "", err
	}
	user, err := workspaceUser(r.ctx, r.root, work, "")
	if err != nil {
		return "", err
	}
	if user != "" {
		return "shared", nil
	}
	if err := releaseSnapshotWorktrees(r.ctx, work); err != nil {
		return "", err
	}
	return "released", nil
}

func cleanControllerJob(ctx context.Context, h endpoint, host, id string) error {
	dir, e := submissionDir(host, id)
	if e != nil {
		return e
	}
	if e = os.MkdirAll(dir, 0700); e != nil {
		return e
	}
	schedule, e := lockUntil(ctx, filepath.Join(dir, "schedule.lock"))
	if e != nil {
		return e
	}
	defer closeBestEffort(schedule)
	owner, e := lockPath(filepath.Join(dir, "worker.lock"), os.O_CREATE)
	if e != nil {
		return e
	}
	if owner == nil {
		return errors.New("job is still being submitted")
	}
	defer closeBestEffort(owner)
	s, e := readInactiveSubmissionProgress(dir)
	if e != nil && !os.IsNotExist(e) {
		return e
	}
	r, invokeErr := h.invoke(ctx, 90*time.Second, false, "clean-job", id)
	if invokeErr == nil && r.code != 0 {
		invokeErr = r.output()
	}
	if invokeErr != nil {
		if s.State != "submit_failed" {
			return invokeErr
		}
		// A failed submission can leave a partial workspace on the node. Its
		// local record goes either way; the node part needs another clean.
		diagnosticf("cx clean: %s:%s: node workspace not cleaned (%v); run cx clean again once the node answers\n", host, id, invokeErr)
	}
	entries, e := os.ReadDir(dir)
	if e != nil {
		return e
	}
	for _, v := range entries {
		if v.IsDir() || v.Name() == "schedule.lock" || v.Name() == "worker.lock" {
			continue
		}
		if e = os.Remove(filepath.Join(dir, v.Name())); e != nil {
			return e
		}
	}
	path, e := routePath(id)
	if e != nil {
		return e
	}
	var saved string
	if e = readJSON(path, &saved); e == nil && saved == host {
		return os.Remove(path)
	} else if e != nil && !os.IsNotExist(e) {
		return e
	}
	return nil
}

func cleanPrivateWork(ctx context.Context, work, scripts string) error {
	if err := releaseSnapshotWorktrees(ctx, work); err != nil {
		return err
	}
	return errors.Join(cleanupError(os.RemoveAll(work), work), cleanupError(os.RemoveAll(scripts), scripts))
}
func releaseSnapshotWorktrees(ctx context.Context, work string) error {
	var m Manifest
	e := readJSON(filepath.Join(work, "input", "manifest.json"), &m)
	if os.IsNotExist(e) {
		return nil
	}
	if e != nil {
		return e
	}
	if e = m.validate(); e != nil {
		return e
	}
	store, e := snapStore()
	if e != nil {
		return e
	}
	return discardSnapshotCheckout(ctx, work, store, m)
}

func discardSnapshotCheckout(ctx context.Context, job, store string, m Manifest) error {
	job, err := filepath.EvalSymlinks(job)
	if err != nil {
		return err
	}
	work := filepath.Join(job, "work")
	for _, r := range slices.Backward(m.Repositories) {
		dst := filepath.Join(work, "tree", r.Path)
		if r.Readonly {
			physical, err := filepath.EvalSymlinks(dst)
			if err != nil && !os.IsNotExist(err) {
				return err
			}
			if err == nil && physical == dst {
				if err := setSnapshotMemberWritable(dst, true); err != nil {
					return err
				}
			}
		}
		mirror := snapGit{ctx: ctx, dir: r.bare(store)}
		if _, err := os.Stat(mirror.dir); os.IsNotExist(err) {
			continue
		} else if err != nil {
			return err
		}
		if err := removeLinkedSnapshotWorktree(mirror, dst); err != nil {
			return err
		}
	}
	if err := cleanupError(os.RemoveAll(work), work); err != nil {
		return err
	}
	// Keep the alternate objects reachable until the checkout is gone.
	var unpinErr error
	for _, r := range m.Repositories {
		mirror := snapGit{ctx: ctx, dir: r.bare(store)}
		if _, err := os.Stat(mirror.dir); os.IsNotExist(err) {
			continue
		} else if err != nil {
			unpinErr = errors.Join(unpinErr, err)
			continue
		}
		unpinErr = errors.Join(unpinErr, unpinCheckoutSnapshots(mirror, job))
	}
	return unpinErr
}
