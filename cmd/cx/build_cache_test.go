package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/djylb/timeshim"
)

func TestCargoCacheKeyFromSource(t *testing.T) {
	root := t.TempDir()
	root, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	checkout := func(job string, paths ...string) (string, []SnapshotRepo) {
		t.Helper()
		work := filepath.Join(root, ".work", job)
		tree := filepath.Join(work, "work", "tree")
		m := Manifest{Main: paths[0], Version: 1}
		for _, path := range paths {
			repo := filepath.Join(tree, path)
			if err := os.MkdirAll(filepath.Join(repo, "crate"), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(repo, "Cargo.toml"), []byte("[workspace]\n"), 0600); err != nil {
				t.Fatal(err)
			}
			m.Repositories = append(m.Repositories, SnapshotRepo{
				Path: path, RepoID: snapSum([]byte(path)), StoreID: snapSum([]byte(path + "/store")), OID: strings.Repeat("a", 40),
			})
		}
		if err := os.Mkdir(filepath.Join(work, "input"), 0700); err != nil {
			t.Fatal(err)
		}
		if err := writeJSON(filepath.Join(work, "input", "manifest.json"), m); err != nil {
			t.Fatal(err)
		}
		return tree, m.Repositories
	}
	single, _ := checkout("flat", "standalone")
	multi, repos := checkout("p/frozen", "one/shared", "two/shared")
	other, _ := checkout("p/later", "one/shared", "two/shared")
	plain := filepath.Join(root, "plain source")
	local := filepath.Join(root, "in-place")
	if err := os.Mkdir(plain, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(local, ".git"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(local, ".git", "HEAD"), []byte("ref: refs/heads/main\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(local, "crate"), 0700); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		source string
		want   string
	}{
		{plain, "plain source"},
		{filepath.Join(local, "crate"), "in-place"},
		{filepath.Join(single, "standalone", "crate"), "standalone"},
		{filepath.Join(multi, "one", "shared", "crate"), repos[0].RepoID},
		{filepath.Join(multi, "two", "shared"), repos[1].RepoID},
		{filepath.Join(other, "two", "shared", "crate"), repos[1].RepoID},
	} {
		t.Run(tc.source, func(t *testing.T) {
			repo, err := cargoRepository(root, tc.source)
			if got := cargoCacheKey("p", "different-job", repo); err != nil || got != "p/"+tc.want {
				t.Fatalf("repository cache key = %q, want p/%s, err = %v", got, tc.want, err)
			}
		})
	}
	if got := cargoCacheKey("", "flat", "standalone"); got != ".job-flat/standalone" {
		t.Fatalf("flat job cache key = %q", got)
	}
}

func TestCargoTargetExplicitEnvironment(t *testing.T) {
	for _, name := range []string{"custom", "empty"} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			custom := filepath.Join(root, "custom-target")
			makeCacheFixture(t, custom, 1000)
			value := custom
			if name == "empty" {
				value = ""
			}
			r := runner{root: root, ctx: t.Context(),
				s: status{Project: "p"},
				c: config{
					Dir: t.TempDir(), RunID: "explicit-target",
					Env:      map[string]string{cargoTargetEnv: value},
					localEnv: []string{cargoTargetEnv + "=profile-default"},
				},
			}
			if err := r.prepareCaches(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				r.releaseCaches()
				info, err := os.Stat(custom)
				if err != nil {
					t.Error(err)
				} else if !info.ModTime().Equal(time.Unix(1000, 0)) {
					t.Errorf("explicit target timestamp changed to %v", info.ModTime())
				}
			})
			cmd := exec.Command(os.Args[0])
			r.c.mark(cmd, "job")
			if !slices.Contains(cmd.Environ(), cargoTargetEnv+"="+value) {
				t.Fatalf("payload environment lost %s=%q", cargoTargetEnv, value)
			}
			if r.c.cacheUse.pin.Target != "" || len(r.c.cacheUse.leases) != 2 || slices.Contains(r.c.Roots, custom) {
				t.Fatal("explicit target was managed as a cx cache")
			}
			if _, err := os.Stat(filepath.Join(cargoCachePath(root), "p")); !os.IsNotExist(err) {
				t.Fatalf("a managed target was created: %v", err)
			}
			var pin cachePin
			if err := readJSON(filepath.Join(cachePins(root), r.c.RunID), &pin); err != nil || pin.Target != "" {
				t.Fatalf("package pin = %+v, err = %v", pin, err)
			}
		})
	}
}

func TestCacheEvictsOnlyRegisteredTreesOnStateMount(t *testing.T) {
	root := t.TempDir()
	guard, err := lockCachePublication(t.Context(), root)
	if err != nil {
		t.Fatal(err)
	}
	closeBestEffort(guard)
	base := filepath.Join(cargoCachePath(root), "p")
	if err = prepareCacheEntry(root, filepath.Join("cargo-target", "p")); err != nil {
		t.Fatal(err)
	}
	makeCacheFixture(t, base, 998)
	oldLease, err := shareCache(filepath.Join(cargoCachePath(root), ".leases", "p"))
	if err != nil {
		t.Fatal(err)
	}
	closeBestEffort(oldLease)
	neverPrepared := filepath.Join(base, "unregistered")
	manual := filepath.Join(base, "manual")
	makeCacheFixture(t, neverPrepared, 999)
	makeCacheFixture(t, manual, 1000)
	for _, key := range []string{"manual", "replaced", "mounted", "mounted-late", "evict"} {
		prepareCacheFixture(t, root, "p", key)
	}
	replaced := filepath.Join(base, "replaced")
	marker, err := os.ReadFile(filepath.Join(replaced, cacheIdentityFile))
	if err != nil {
		t.Fatal(err)
	}
	if renameErr := os.Rename(replaced, filepath.Join(root, "retired")); renameErr != nil {
		t.Fatal(renameErr)
	}
	makeCacheFixture(t, replaced, 1001)
	if writeErr := os.WriteFile(filepath.Join(replaced, cacheIdentityFile), marker, 0600); writeErr != nil {
		t.Fatal(writeErr)
	}

	// Inject a mount ID change without a privileged bind mount. The mount
	// root and its parent are both genuine directories on the same device.
	mountpoint := filepath.Join(base, "mounted", "nested", "bind")
	lateMount := filepath.Join(base, "mounted-late", "bind")
	evict := filepath.Join(base, "evict")
	makeCacheFixture(t, mountpoint, 1002)
	makeCacheFixture(t, lateMount, 1003)
	makeCacheFixture(t, evict, 1004)
	lateProbes := 0
	_, err = trimCacheTrees(t.Context(), root, 0, func() diskStatus { return diskStatus{} }, func(f *os.File) (uint64, error) {
		name := filepath.Clean(f.Name())
		if strings.HasSuffix(name, filepath.Join("mounted", "nested", "bind")) {
			return 2, nil
		}
		if filepath.Base(name) == "bind" { // The entry has a new name once it is moved aside.
			lateProbes++
			if lateProbes > 1 {
				return 2, nil
			}
		}
		return 1, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if lateProbes != 2 {
		t.Fatalf("visits to mount introduced after sizing: %d", lateProbes)
	}
	// The eviction had moved this entry aside before it found the mount.
	moved, err := filepath.Glob(filepath.Join(root, "cache", cacheRemovalDir, "*", "bind"))
	if err != nil || len(moved) != 1 {
		t.Fatalf("entry with a late mount: %v, %v", moved, err)
	}
	for _, path := range []string{base, neverPrepared, manual, replaced, mountpoint, moved[0]} {
		if b, err := os.ReadFile(filepath.Join(path, "data")); err != nil || string(b) != "x" {
			t.Fatalf("protected sentinel in %s: %q, %v", path, b, err)
		}
	}
	for _, path := range []string{evict, cargoTargetLease(root, "p/unregistered")} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("unexpected %s: %v", path, err)
		}
	}
}

// A volume can get another device number each time it is attached.
func reattachedKey(key string) string {
	_, file, _ := strings.Cut(key, ":")
	return "fffff:" + file
}

func TestCacheRegistrationSurvivesDeviceChange(t *testing.T) {
	root := t.TempDir()
	prepareCacheFixture(t, root, "p", "reattached")
	prepareCacheFixture(t, root, "p", "replaced")
	partition := filepath.Join(goBuildPartitions, "reattached")
	for _, dir := range []string{packageCachePath(root), filepath.Join(root, "cache", goBuildPartitions)} {
		if err := ensureCacheDir(dir); err != nil {
			t.Fatal(err)
		}
	}
	if err := prepareCacheEntry(root, partition); err != nil {
		t.Fatal(err)
	}
	lease, err := shareCache(goBuildLease(root, "reattached"))
	if err != nil {
		t.Fatal(err)
	}
	closeBestEffort(lease)
	for rel, suffix := range map[string]string{
		filepath.Join("cargo-target", "p", "reattached"): "",
		filepath.Join("cargo-target", "p", "replaced"):   "0",
		partition: "",
	} {
		var id cacheIdentity
		if err := readJSON(cacheRecord(root, rel), &id); err != nil {
			t.Fatal(err)
		}
		makeCacheFixture(t, filepath.Join(root, "cache", rel), 1000)
		id.Directory = reattachedKey(id.Directory) + suffix
		if err := writeJSON(cacheRecord(root, rel), id); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := trimCaches(t.Context(), root, 0, func() diskStatus { return diskStatus{} }); err != nil {
		t.Fatal(err)
	}
	for path, kept := range map[string]bool{
		filepath.Join(cargoCachePath(root), "p", "reattached"): false,
		filepath.Join(cargoCachePath(root), "p", "replaced"):   true,
		filepath.Join(root, "cache", partition):                false,
	} {
		if _, err := os.Stat(path); (err == nil) != kept {
			t.Errorf("%s kept = %v, want %v", path, err == nil, kept)
		}
	}
}

func TestCacheDeletionLeavesPublicationUnlocked(t *testing.T) {
	root := t.TempDir()
	prepareCacheFixture(t, root, "p", "repo")
	target := filepath.Join(cargoCachePath(root), "p", "repo")
	makeCacheFixture(t, filepath.Join(target, "debug"), 1000)
	removing := filepath.Join(root, "cache", cacheRemovalDir)
	interrupted := filepath.Join(removing, "interrupted")
	makeCacheFixture(t, filepath.Join(interrupted, "debug"), 1000)
	deleting := false
	_, err := trimCacheTrees(t.Context(), root, 0, func() diskStatus { return diskStatus{} }, func(f *os.File) (uint64, error) {
		if _, err := os.Stat(interrupted); os.IsNotExist(err) && filepath.Base(filepath.Clean(f.Name())) == "debug" {
			if _, err = os.Stat(target); os.IsNotExist(err) {
				guard, err := lockPath(filepath.Join(cargoCachePath(root), ".leases", cachePublishLock), 0)
				if err != nil || guard == nil {
					t.Errorf("publication lock during deletion: %v, %v", guard, err)
				} else {
					closeBestEffort(guard)
				}
				deleting = true
			}
		}
		return cacheMountID(f)
	})
	if err != nil || !deleting {
		t.Fatalf("deletion observed = %t, err = %v", deleting, err)
	}
	if left, err := os.ReadDir(removing); err != nil || len(left) != 0 {
		t.Fatalf("entries left after the scan: %v, %v", left, err)
	}
}

func TestPrepareCachesDuringCacheMeasurement(t *testing.T) {
	root := t.TempDir()
	source := prepareCacheFixture(t, root, "p", "repo")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	r := waitFixture(t, root, "p/new", status{Project: "p", Job: "new", RunID: "new", State: "queued"})
	r.root, r.ctx, r.c.Dir = root, ctx, source
	defer r.releaseCaches()
	probe := func() diskStatus { return diskStatus{} }
	prepared := false
	trim := func(ctx context.Context, root string, limit uint64, probe func() diskStatus) (diskStatus, error) {
		return trimCacheTrees(ctx, root, limit, probe, func(f *os.File) (uint64, error) {
			if !prepared && filepath.Base(f.Name()) == "repo" {
				// Pause the real directory walk until another runner has
				// published its leases and pin in this same target.
				if err := r.prepareCaches(); err != nil {
					return 0, err
				}
				prepared = true
			}
			return cacheMountID(f)
		})
	}
	if err := coordinateCacheScan(ctx, root, 1, false, probe, trim); err != nil {
		t.Fatal(err)
	}
	if !prepared || r.c.cacheUse == nil || len(r.c.cacheUse.leases) != 3 {
		t.Fatal("runner did not acquire its cache leases during measurement")
	}
	var pin cachePin
	if err := readJSON(r.c.cacheUse.path, &pin); err != nil || pin.Target != "p/repo" {
		t.Fatalf("published pin = %+v, err = %v", pin, err)
	}
}

func TestCacheEvictionRevalidatesMeasuredCandidate(t *testing.T) {
	for _, change := range []string{"lease", "pin", "registration", "disk recovered"} {
		t.Run(change, func(t *testing.T) {
			root := t.TempDir()
			prepareCacheFixture(t, root, "p", "repo")
			target := filepath.Join(cargoCachePath(root), "p", "repo")
			makeCacheFixture(t, target, 1000)
			cache, mount, err := openCacheTree(root, cacheMountID)
			if err != nil {
				t.Fatal(err)
			}
			defer closeBestEffort(cache)
			row, err := loadCacheCandidate(cache, root, filepath.Join("cargo-target", "p", "repo"), cargoTargetLease(root, "p/repo"), false)
			if err != nil {
				t.Fatal(err)
			}
			partial, err := sizeCacheTree(t.Context(), cache, &row, mount, cacheMountID)
			if err != nil || partial || row.bytes != 1 {
				t.Fatalf("initial measurement = %d, partial = %t, err = %v", row.bytes, partial, err)
			}
			switch change {
			case "lease":
				lease, shareErr := shareCache(row.lease)
				if shareErr != nil {
					t.Fatal(shareErr)
				}
				defer closeBestEffort(lease)
			case "pin":
				pid := os.Getpid()
				if err = writeJSON(filepath.Join(cachePins(root), "new"), cachePin{Target: "p/repo", PID: pid, Started: processStart(pid)}); err != nil {
					t.Fatal(err)
				}
			case "registration":
				// Even a valid new registration at the same inode is a different entry.
				id := row.registration
				id.Nonce += "-new"
				if err = writeJSON(cacheRecord(root, row.path), id); err != nil {
					t.Fatal(err)
				}
				if err = os.WriteFile(filepath.Join(target, cacheIdentityFile), []byte(id.Nonce), 0600); err != nil {
					t.Fatal(err)
				}
			}
			overBudget := change != "disk recovered"
			disk, removed, err := evictCacheCandidate(t.Context(), root, cache, row, overBudget, func() diskStatus { return diskStatus{} }, mount, cacheMountID)
			if err != nil || removed || disk.cacheScanIncomplete != overBudget {
				t.Fatalf("removed = %t, incomplete = %t, err = %v", removed, disk.cacheScanIncomplete, err)
			}
			if b, err := os.ReadFile(filepath.Join(target, "data")); err != nil || string(b) != "x" {
				t.Fatalf("protected artifact = %q, err = %v", b, err)
			}
		})
	}
}

func TestCompleteCacheScanPreservesRepublishedPin(t *testing.T) {
	root := t.TempDir()
	source := prepareCacheFixture(t, root, "p", "repo")
	const run = "resumed"
	pinPath := filepath.Join(cachePins(root), run)
	if err := writeJSON(pinPath, cachePin{Target: "p/repo"}); err != nil {
		t.Fatal(err)
	}
	pid := os.Getpid()
	r := runner{root: root, ctx: t.Context(), c: config{Dir: source, RunID: run},
		s: status{Project: "p", Job: run, PID: pid, RunnerStart: processStart(pid)}}
	defer r.releaseCaches()
	trim := func(ctx context.Context, root string, limit uint64, probe func() diskStatus) (diskStatus, error) {
		result, err := trimCaches(ctx, root, limit, probe)
		if err != nil {
			return result, err
		}
		if !slices.Contains(result.cacheMeasurement.expiredRuns, run) {
			t.Fatal("fixture pin did not expire")
		}
		return result, r.prepareCaches()
	}
	if err := coordinateCacheScan(t.Context(), root, 1, false, func() diskStatus { return diskStatus{} }, trim); err != nil {
		t.Fatal(err)
	}
	var pin cachePin
	if err := readJSON(pinPath, &pin); err != nil || pin.PID != pid {
		t.Fatalf("republished pin = %+v, err = %v", pin, err)
	}
	if use, err := readGoBuildPin(root, run, pin); err != nil || use != r.c.cacheUse.goBuild {
		t.Fatalf("republished partition binding = %+v, err = %v", use, err)
	}
}

func TestPrepareCachesPublishesWaitReason(t *testing.T) {
	f := newControllerFixture(t)
	root := filepath.Join(f.home, "state")
	r := waitFixture(t, root, "p/cache-wait", status{Project: "p", Job: "cache-wait", RunID: "cache-wait", State: "running"})
	// Also covers the CLI calls below, so it only guards against a hang.
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	clock := timeshim.NewFake(time.Now())
	r.root, r.c.Dir, r.ctx = root, t.TempDir(), clockContext(ctx, clock)
	guard, err := lockCachePublication(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- r.prepareCaches() }()
	defer func() {
		closeBestEffort(guard)
		if err := <-done; err != nil {
			t.Error(err)
		} else {
			r.releaseCaches()
		}
		if r.s.State != "running" || r.s.QueueReason != "" {
			t.Errorf("state after acquiring the publication lock = %s (%s)", r.s.State, r.s.QueueReason)
		}
	}()
	if err := clock.WaitDeadline(ctx, clock.Now().Add(slotQueueGrace)); err != nil {
		t.Fatal(err)
	}
	clock.Advance(slotQueueGrace)
	if _, err := awaitFixtureStatus(ctx, r.dir, func(s status) bool { return s.QueueReason != "" }); err != nil {
		t.Fatal(err)
	}
	out := cliOutput(t, 0, nil, f.cx, "ls", "--all", "--brief")
	if !strings.Contains(string(out), "queued (waiting for cache maintenance)") {
		t.Fatalf("cache wait missing from listing: %s", out)
	}
	// The wait ends by itself, so a waiter keeps waiting instead of exiting 13.
	cliOutput(t, 124, nil, f.cx, "wait", "local:p/cache-wait", "--timeout", "1s")
	cliOutput(t, 124, nil, f.cx, "wait", "--any", "--from-start", "--all-sessions", "--timeout", "1s")
}

func TestCacheMaintenanceCoalescesAcrossQueueTickets(t *testing.T) {
	h := commands(t)
	policy, err := readHostConfig(h.root)
	if err != nil {
		t.Fatal(err)
	}
	minimum := ^uint64(0)
	policy.MinFreeBytes = &minimum
	if err := writeJSON(filepath.Join(h.root, hostConfigName), policy); err != nil {
		t.Fatal(err)
	}
	probe := func() diskStatus { return diskStatus{minimum: minimum} }
	acquired, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	var scans atomic.Int32
	trim := func(ctx context.Context, _ string, _ uint64, probe func() diskStatus) (diskStatus, error) {
		if scans.Add(1) == 1 {
			close(acquired)
			select {
			case <-release:
			case <-ctx.Done():
				return diskStatus{}, ctx.Err()
			}
		}
		return probe(), nil
	}
	go func() {
		done <- coordinateCacheScan(h.ctx, h.root, policy.cacheMaxBytes(0), false, probe, trim)
	}()
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	select {
	case <-acquired:
	case err := <-done:
		t.Fatalf("maintenance failed before acquiring lock: %v", err)
	case <-h.ctx.Done():
		t.Fatal(h.ctx.Err())
	}

	for _, job := range []string{"queue-a", "queue-b", "queue-c"} {
		h.start(job, []string{"--queue-timeout", "2m"}, "after-parent")
	}
	// Every ticket can report disk pressure and process close while the one
	// expensive scan still holds the host maintenance lock.
	for _, job := range []string{"queue-a", "queue-b", "queue-c"} {
		h.cli(exitQueued, "wait", "--job", "p/"+job, "--timeout", "2m")
		closeCtx, cancel := context.WithCancel(h.ctx)
		closeHarness := *h
		closeHarness.ctx = closeCtx
		closeHarness.cli(0, "close", "--job", "p/"+job)
		cancel()
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if err := coordinateCacheScan(h.ctx, h.root, policy.cacheMaxBytes(0), false, probe, trim); err != nil {
			t.Fatal(err)
		}
	}
	if calls := scans.Load(); calls != 1 {
		t.Fatalf("full scans after three contenders: %d", calls)
	}
}

func cacheFixturePaths() []string {
	return []string{
		filepath.Join(os.Getenv("CARGO_TARGET_DIR"), "using-cache"),
		filepath.Join(os.Getenv("npm_config_cache"), "using-cache"),
	}
}

func launchCacheFixture() (launchErr error) {
	// Leave the inherited process group as the only link to the run.
	child := exec.Command("/bin/sh", "-c", `unset CXRUN_RUN; exec 3>&- 4>&-; exec "$1" fixture-command cache-child`,
		"fixture", os.Args[0])
	if err := child.Start(); err != nil {
		return err
	}
	defer func() {
		if releaseErr := child.Process.Release(); releaseErr != nil {
			launchErr = errors.Join(launchErr, releaseErr)
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), fixtureLimit)
	defer cancel()
	if err := awaitFixtureFile(ctx, "cache-child.json"); err != nil {
		return err
	}
	return awaitFixtureFile(ctx, "cache-parent-finish")
}

func useCacheFixture() error {
	paths := cacheFixturePaths()
	for _, path := range paths {
		if err := os.WriteFile(path, []byte("background payload"), 0600); err != nil {
			return err
		}
	}
	pid := os.Getpid()
	if err := writeJSON("cache-child.json", process{PID: pid, Start: processStart(pid)}); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), fixtureLimit)
	defer cancel()
	return awaitFixtureCondition(ctx, func() (bool, error) {
		if ready, err := fileExists("cache-finish"); ready || err != nil {
			return ready, err
		}
		for _, path := range paths {
			if _, err := os.Stat(path); err != nil {
				return false, err
			}
		}
		return false, nil
	})
}

func TestBackgroundCacheUseOutlivesForegroundRunner(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the Windows runner reaps the process tree before terminal publication")
	}
	// The runner ends leftovers that carry the run marker, see TestDetachedSleepLifecycle.
	// One without the marker survives and must keep its caches.
	h := commands(t)
	t.Cleanup(func() {
		for _, name := range []string{"cache-parent-finish", "cache-finish"} {
			_ = os.WriteFile(filepath.Join(h.work, name), nil, 0600)
		}
	})
	policy, err := readHostConfig(h.root)
	if err != nil {
		t.Fatal(err)
	}
	limit := uint64(1)
	policy.CacheMaxBytes = &limit
	if err := writeJSON(filepath.Join(h.root, hostConfigName), policy); err != nil {
		t.Fatal(err)
	}
	var run status
	args := []string{"start", "--project", "p", "--job", "bg-cache", "--dir", h.work, "--cmd",
		"--", h.exe, "fixture-command", "cache-parent"}
	started := h.cli(0, args...)
	if err := json.Unmarshal([]byte(started), &run); err != nil || run.PID == 0 || run.RunnerStart == 0 {
		t.Fatalf("runner identity: %s, %v", started, err)
	}
	if err := os.WriteFile(filepath.Join(h.work, "cache-parent-finish"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	h.cli(0, "wait", "--job", "p/bg-cache", "--timeout", "2m")
	awaitExit := func(p process) {
		t.Helper()
		if err := waitFixtureProcess(h.ctx, p); err != nil {
			t.Fatalf("process %d did not exit: %v", p.PID, err)
		}
	}
	awaitExit(process{PID: run.PID, Start: run.RunnerStart})
	var background process
	if err := readJSON(filepath.Join(h.work, "cache-child.json"), &background); err != nil {
		t.Fatal(err)
	}
	if current := processStart(background.PID); !sameProcess(background.Start, current) {
		t.Fatalf("background consumer %d did not survive foreground runner: start=%d, current=%d", background.PID, background.Start, current)
	}
	// A subsequent runner using the same run ID must retain the preceding
	// runner's process group after opening and closing its own leases.
	resumed := runner{root: h.root, ctx: h.ctx, s: status{Project: "p"}, c: config{RunID: run.RunID, Dir: h.work}}
	if err := resumed.prepareCaches(); err != nil {
		t.Fatal(err)
	}
	resumed.releaseCaches()
	probe := func() diskStatus { return diskStatus{} }
	if _, err := trimCaches(h.ctx, h.root, 1, probe); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(cargoCachePath(h.root), "p", filepath.Base(h.work))
	npm := filepath.Join(packageCachePath(h.root), "npm")
	for _, path := range []string{target, npm} {
		if b, err := os.ReadFile(filepath.Join(path, "using-cache")); err != nil || string(b) != "background payload" {
			t.Fatalf("active cache %s was evicted: %q, %v", path, b, err)
		}
	}
	if err := os.WriteFile(filepath.Join(h.work, "cache-finish"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	awaitExit(background)
	if _, err := trimCaches(h.ctx, h.root, 1, probe); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{target, npm} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("released cache %s was not evicted: %v", path, err)
		}
	}
}

func TestHealthyDiskPeriodicScanReclaimsUnleasedCache(t *testing.T) {
	root := t.TempDir()
	guard, err := lockCachePublication(t.Context(), root)
	if err != nil {
		t.Fatal(err)
	}
	closeBestEffort(guard)
	// Model the reported overage with a 20-byte budget and 48-byte footprint.
	const limit = 20
	for key, size := range map[string]int{"pinned": 30, "idle": 18} {
		prepareCacheFixture(t, root, "p", key)
		if writeErr := os.WriteFile(filepath.Join(cargoCachePath(root), "p", key, "data"), make([]byte, size), 0600); writeErr != nil {
			t.Fatal(writeErr)
		}
	}
	pinned, err := shareCache(cargoTargetLease(root, "p/pinned"))
	if err != nil {
		t.Fatal(err)
	}
	defer closeBestEffort(pinned)
	probe := func() diskStatus { return diskStatus{free: 100, minimum: 10} }
	clock := timeshim.NewFake(time.Unix(1000, 0))
	ctx := clockContext(t.Context(), clock)
	if err := coordinateCacheScan(ctx, root, limit, false, probe, trimCaches); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(cargoCachePath(root), "p", "idle")); !os.IsNotExist(err) {
		t.Errorf("idle target should have been reclaimed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(cargoCachePath(root), "p", "pinned", "data")); err != nil {
		t.Errorf("pinned target should survive: %v", err)
	}
	f := fields{}
	addCacheWarning(f, root, limit)
	if got := f["cache_warning"]; got != "pinned cache exceeds cache_max_bytes (30 > 20 bytes at last scan 1970-01-01T00:16:40Z); 30 protected bytes, 18 reclaimable bytes before maintenance, 0 released terminal run pins" {
		t.Errorf("unexpected warning for pinned cache over budget: %v", got)
	}
	closeBestEffort(pinned)
	if err := coordinateCacheScan(ctx, root, limit, false, probe, trimCaches); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(cargoCachePath(root), "p", "pinned")
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("scan should have been coalesced: %v", err)
	}
	clock.Advance(diskRecoveryInterval)
	if err := coordinateCacheScan(ctx, root, limit, false, probe, trimCaches); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("later scan should evict the released target: %v", err)
	}
	clear(f)
	addCacheWarning(f, root, limit)
	if f["cache_warning"] != nil {
		t.Fatalf("warning should clear after the next scan: %v", f)
	}
}

func TestGoModuleCacheEvictionRestoresWritePermission(t *testing.T) {
	root := t.TempDir()
	guard, err := lockCachePublication(t.Context(), root)
	if err != nil {
		t.Fatal(err)
	}
	closeBestEffort(guard)
	rel := filepath.Join("packages", goModuleCacheDir)
	if err = prepareCacheEntry(root, rel); err != nil {
		t.Fatal(err)
	}
	lease, err := shareCache(filepath.Join(packageCachePath(root), ".lease"))
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "cache", rel)
	module := makeReadOnlyCacheFixture(t, path)
	probe := func() diskStatus { return diskStatus{} }
	disk, err := trimCaches(t.Context(), root, 0, probe)
	closeBestEffort(lease)
	if err != nil || disk.cacheMeasurement == nil || len(disk.cacheMeasurement.PinnedEntries) != 1 || disk.cacheMeasurement.PinnedEntries[0].Bytes == 0 {
		t.Fatalf("leased module cache: %+v, %v", disk, err)
	}
	if _, err := os.Stat(module); err != nil {
		t.Fatal(err)
	}
	if _, err := trimCaches(t.Context(), root, 0, probe); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("read-only module cache should have been reclaimed: %v", err)
	}
}

func makeReadOnlyCacheFixture(t *testing.T, root string) string {
	t.Helper()
	dir := filepath.Join(root, "module@v1.0.0")
	file := filepath.Join(dir, "go.mod")
	t.Cleanup(func() {
		if _, err := os.Stat(file); err == nil {
			_ = os.Chmod(file, 0600)
		}
		if _, err := os.Stat(dir); err == nil {
			_ = os.Chmod(dir, 0700)
		}
	})
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte("module example.test/module\n"), 0400); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0500); err != nil {
		t.Fatal(err)
	}
	return file
}

func TestCacheBudgetDefaultAndExplicitZero(t *testing.T) {
	host := &hostConfig{}
	for _, tc := range []struct{ total, want uint64 }{
		{100_000_000_000, 10_000_000_000},
		{1_000_000_000_000, 50_000_000_000},
		{0, 50_000_000_000},
	} {
		if got := host.cacheMaxBytes(tc.total); got != tc.want {
			t.Errorf("volume %d: budget %d, want %d", tc.total, got, tc.want)
		}
	}
	var limit uint64
	host.CacheMaxBytes = &limit
	if got := host.cacheMaxBytes(100_000_000_000); got != limit {
		t.Errorf("explicit zero budget resolved to %d", got)
	}
}

func TestCacheScanKeepsMeasuredBytesWhenSubdirectoryDisappears(t *testing.T) {
	root := t.TempDir()
	guard, err := lockCachePublication(t.Context(), root)
	if err != nil {
		t.Fatal(err)
	}
	closeBestEffort(guard)
	prepareCacheFixture(t, root, "p", "pinned")
	prepareCacheFixture(t, root, "p", "idle")
	idle := filepath.Join(cargoCachePath(root), "p", "idle")
	if err = os.WriteFile(filepath.Join(idle, "data"), []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	expiredPin := filepath.Join(cachePins(root), "closed-run")
	if err = writeFixtureStatus(filepath.Join(root, "p", "closed"), status{
		Job: "closed", Project: "p", RunID: "closed-run", State: "done",
	}); err != nil {
		t.Fatal(err)
	}
	if err = writeJSON(expiredPin, cachePin{Job: "p/closed", Target: "p/idle"}); err != nil {
		t.Fatal(err)
	}
	base := filepath.Join(cargoCachePath(root), "p", "pinned")
	for _, name := range []string{"a-before", "z-after"} {
		if writeErr := os.WriteFile(filepath.Join(base, name), make([]byte, 6), 0600); writeErr != nil {
			t.Fatal(writeErr)
		}
	}
	if err = os.Mkdir(filepath.Join(base, "m-vanished"), 0700); err != nil {
		t.Fatal(err)
	}
	pinned, err := shareCache(cargoTargetLease(root, "p/pinned"))
	if err != nil {
		t.Fatal(err)
	}
	defer closeBestEffort(pinned)

	const limit = 10
	probe := func() diskStatus { return diskStatus{free: 100, minimum: 10} }
	clock := timeshim.NewFake(time.Unix(1000, 0))
	ctx := clockContext(t.Context(), clock)
	previous := clock.Now().Add(-time.Hour)
	if err = writeJSON(cacheScanPath(root), cacheScanStamp{PinnedBytes: 30, Measurement: &cacheMeasurement{
		AsOf: previous, PinnedEntries: []pinnedCacheEntry{{Path: "cargo-target/p/pinned", Bytes: 30, Source: "held_lease"}},
	}}); err != nil {
		t.Fatal(err)
	}
	faults := 0
	trim := func(ctx context.Context, root string, limit uint64, probe func() diskStatus) (diskStatus, error) {
		return trimCacheTrees(ctx, root, limit, probe, func(f *os.File) (uint64, error) {
			if filepath.Base(f.Name()) == "m-vanished" {
				faults++
				return 0, os.ErrNotExist
			}
			return 1, nil
		})
	}
	if err = coordinateCacheScan(ctx, root, limit, false, probe, trim); err != nil {
		t.Fatal(err)
	}
	if faults != 1 {
		t.Fatalf("expected one missing subdirectory during sizing, got %d", faults)
	}
	if _, err = os.Stat(idle); !os.IsNotExist(err) {
		t.Errorf("measured siblings should put the cache over budget and trigger eviction: %v", err)
	}
	f := fields{}
	addCacheWarning(f, root, limit)
	if got := f["cache_warning"]; got != "pinned cache exceeds cache_max_bytes (30 > 10 bytes at "+previous.UTC().Format(time.RFC3339Nano)+")" {
		t.Errorf("partial scan should preserve the previous warning, got %v", got)
	}
	var stamp cacheScanStamp
	if err = readJSON(cacheScanPath(root), &stamp); err != nil || stamp.Status != "partial" ||
		stamp.Measurement == nil || !stamp.Measurement.AsOf.Equal(previous) || stamp.PinnedBytes != 30 {
		t.Fatalf("partial scan replaced the earlier measurement: %+v, %v", stamp, err)
	}
	if _, err = os.Stat(expiredPin); err != nil {
		t.Fatalf("partial scan discarded unpublished pin release: %v", err)
	}

	if err = os.Remove(filepath.Join(base, "m-vanished")); err != nil {
		t.Fatal(err)
	}
	closeBestEffort(pinned)
	clock.Advance(diskRecoveryInterval)
	if err = coordinateCacheScan(ctx, root, 12, false, probe, trimCaches); err != nil {
		t.Fatal(err)
	}
	if err = readJSON(cacheScanPath(root), &stamp); err != nil || stamp.Status != "complete" ||
		stamp.Measurement == nil || !slices.Contains(stamp.Measurement.ReleasedPins, cacheRunPin{
		Run: "closed-run", Job: "p/closed", Target: "p/idle", Reason: "terminal", LegacyGoBuild: true,
	}) {
		t.Fatalf("healthy scan did not retain evidence of the terminal pin release: %+v, %v", stamp.Measurement, err)
	}
	if _, err = os.Stat(expiredPin); !os.IsNotExist(err) {
		t.Fatalf("published terminal pin was not removed: %v", err)
	}
	clear(f)
	addCacheWarning(f, root, limit)
	if f["cache_warning"] != nil {
		t.Fatalf("complete scan should clear the warning after eviction: %v", f)
	}
}

func TestCacheScanKeepsMeasurementWhenRootIsSkipped(t *testing.T) {
	for _, kind := range []string{"symlink", "other-mount"} {
		t.Run(kind, func(t *testing.T) {
			root := t.TempDir()
			cache := filepath.Join(root, "cache")
			if kind == "symlink" {
				if err := os.Symlink(t.TempDir(), cache); err != nil {
					if runtime.GOOS == "windows" {
						t.Skipf("cannot create a directory symlink: %v", err)
					}
					t.Fatal(err)
				}
			} else if err := os.Mkdir(cache, 0700); err != nil {
				t.Fatal(err)
			}
			clock := timeshim.NewFake(time.Unix(2000, 0))
			previous := clock.Now().Add(-time.Hour)
			stampPath := filepath.Join(root, "scan.json")
			if err := writeJSON(stampPath, cacheScanStamp{Finished: previous, Status: "complete", PinnedBytes: 17,
				Measurement: &cacheMeasurement{AsOf: previous, CategoryBytes: map[string]uint64{"cargo-target": 19}},
			}); err != nil {
				t.Fatal(err)
			}
			ctx := clockContext(t.Context(), clock)
			trim := func(ctx context.Context, root string, limit uint64, probe func() diskStatus) (diskStatus, error) {
				return trimCacheTrees(ctx, root, limit, probe, func(f *os.File) (uint64, error) {
					if kind == "symlink" {
						t.Fatal("scan followed a symlink root")
					}
					if filepath.Clean(f.Name()) == cache {
						return 2, nil
					}
					return 1, nil
				})
			}
			if _, err := scanCaches(ctx, root, stampPath, 1, false, clock.Now(), func() diskStatus { return diskStatus{} }, trim); err != nil {
				t.Fatal(err)
			}
			var stamp cacheScanStamp
			if err := readJSON(stampPath, &stamp); err != nil || stamp.Status != "partial" || !stamp.Finished.Equal(clock.Now()) ||
				stamp.PinnedBytes != 17 || stamp.Measurement == nil || !stamp.Measurement.AsOf.Equal(previous) ||
				stamp.Measurement.CategoryBytes["cargo-target"] != 19 {
				t.Fatalf("skipped root replaced previous measurement: %+v, %v", stamp, err)
			}
		})
	}
}

func TestHostCacheScanReport(t *testing.T) {
	f := newControllerFixture(t)
	root := filepath.Join(f.home, "state")
	report := func() cacheScanStamp {
		t.Helper()
		var stamp cacheScanStamp
		if err := json.Unmarshal(cliOutput(t, 0, nil, f.cx, "host", "local", "--cache"), &stamp); err != nil {
			t.Fatal(err)
		}
		return stamp
	}
	if stamp := report(); stamp.Status != "never_scanned" || stamp.Measurement != nil {
		t.Fatalf("absent stamp: %+v", stamp)
	}
	if _, err := os.Stat(filepath.Join(root, "cache")); !os.IsNotExist(err) {
		t.Fatalf("cache query created cache storage: %v", err)
	}
	other := prepareCacheFixture(t, root, "p", "other")
	shared := prepareCacheFixture(t, root, "p", "shared")
	r := runner{root: root, ctx: t.Context(), s: status{Project: "p", Job: "first", PID: os.Getpid(), RunnerStart: processStart(os.Getpid())},
		c: config{Dir: shared, RunID: "first-run"}}
	if err := r.prepareCaches(); err != nil {
		t.Fatal(err)
	}
	defer r.releaseCaches()
	lease, err := shareCache(cargoTargetLease(root, "p/"+filepath.Base(other)))
	if err != nil {
		t.Fatal(err)
	}
	defer closeBestEffort(lease)
	for rel, size := range map[string]int{"cargo-target/p/other": 26, "cargo-target/p/shared": 10, "packages/go-mod": 12} {
		if err = os.WriteFile(filepath.Join(root, "cache", rel, "data"), make([]byte, size), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err = writeJSON(cacheScanPath(root), fields{"pinned_bytes": 91}); err != nil {
		t.Fatal(err)
	}
	if stamp := report(); stamp.Status != "legacy" || stamp.PinnedBytes != 91 || stamp.Measurement != nil {
		t.Fatalf("old stamp: %+v", stamp)
	}
	clock := timeshim.NewFake(time.Unix(1000, 0))
	ctx := clockContext(t.Context(), clock)
	if err = coordinateCacheScan(ctx, root, 1, false, func() diskStatus { return diskStatus{} }, trimCaches); err != nil {
		t.Fatal(err)
	}
	stamp := report()
	m := stamp.Measurement
	if stamp.Status != "complete" || stamp.PinnedBytes != 48 || m == nil || !m.AsOf.Equal(clock.Now()) ||
		m.CategoryBytes["cargo-target"] != 36 || m.CategoryBytes["packages/go-mod"] != 12 || !m.CheckedPins ||
		len(m.RunPins) != 1 || m.RunPins[0] != (cacheRunPin{Run: "first-run", Job: "p/first", Target: "p/shared", GoBuild: r.c.cacheUse.goBuild.Partition, Reason: "runner"}) ||
		len(m.PinnedEntries) != 3 ||
		!slices.ContainsFunc(m.PinnedEntries, func(entry pinnedCacheEntry) bool {
			return entry.Path == "cargo-target/p/other" && entry.Bytes == 26 && entry.Source == "held_lease" && !entry.LastUsed.IsZero()
		}) ||
		!slices.ContainsFunc(m.PinnedEntries, func(entry pinnedCacheEntry) bool {
			return entry.Path == "cargo-target/p/shared" && entry.Bytes == 10 && entry.Source == "run_pin"
		}) ||
		!slices.ContainsFunc(m.PinnedEntries, func(entry pinnedCacheEntry) bool {
			return entry.Path == "packages/go-mod" && entry.Bytes == 12 && entry.Source == "run_pin"
		}) {
		t.Fatalf("unexpected scan attribution: %+v, %+v", stamp, m)
	}
	clock.Advance(diskRecoveryInterval)
	failure := errors.New("fixture scan failed")
	err = coordinateCacheScan(ctx, root, 1, false, func() diskStatus { return diskStatus{} },
		func(context.Context, string, uint64, func() diskStatus) (diskStatus, error) {
			return diskStatus{}, failure
		})
	if !errors.Is(err, failure) {
		t.Fatalf("expected scan failure, got %v", err)
	}
	stamp = report()
	if stamp.Status != "failed" || !stamp.Finished.Equal(clock.Now()) || stamp.Measurement == nil ||
		!stamp.Measurement.AsOf.Equal(m.AsOf) || stamp.PinnedBytes != 48 {
		t.Fatalf("failed attempt changed measurement or times: %+v", stamp)
	}
	cliOutput(t, 2, nil, f.cx, "host", "local", "--cache", "--set", "cache_max_bytes=1")
}

func TestCacheReportKeepsLargestEntriesAndCompleteTotal(t *testing.T) {
	m := &cacheMeasurement{}
	var want uint64
	for i := range cacheReportRows + 3 {
		size := uint64(i + 1)
		want += size
		m.PinnedEntries = append(m.PinnedEntries, pinnedCacheEntry{Bytes: size})
		m.RunPins = append(m.RunPins, cacheRunPin{})
	}
	if got := m.finish(time.Unix(100, 0)); got != want || len(m.PinnedEntries) != cacheReportRows || m.OmittedEntries != 3 ||
		len(m.RunPins) != cacheReportRows || m.OmittedRuns != 3 || m.PinnedEntries[0].Bytes != cacheReportRows+3 ||
		m.PinnedEntries[cacheReportRows-1].Bytes != 4 {
		t.Fatalf("retained %d entries, %d runs, %d of %d bytes", len(m.PinnedEntries), len(m.RunPins), got, want)
	}
}

func TestCacheScanDeduplicatesObjectsAndProtectsCurrentRunPins(t *testing.T) {
	f := newControllerFixture(t)
	root := filepath.Join(f.home, "state")
	cliOutput(t, 0, nil, f.cx, "host", "local", "--set", "cache_max_bytes=1")
	for _, job := range []struct {
		name, state string
		size        int
	}{
		{"active", "running", 4},
		{"resumable", "waiting", 8},
		{"closed-one", "done", 0},
		{"closed-two", "done", 0},
	} {
		name := job.name
		prepareCacheFixture(t, root, "p", name)
		r := waitFixture(t, root, "p/"+name, status{Job: name, Project: "p", RunID: name, State: job.state})
		pin := cachePin{Job: "p/" + name, Target: "p/" + name}
		switch job.state {
		case "running":
			pin.PID, pin.Started = os.Getpid(), processStart(os.Getpid())
		case "done":
			if err := r.saveTerminal(); err != nil {
				t.Fatal(err)
			}
		}
		if err := writeJSON(filepath.Join(cachePins(root), name), pin); err != nil {
			t.Fatal(err)
		}
		if job.size > 0 {
			if err := os.WriteFile(filepath.Join(cargoCachePath(root), "p", name, "private"), make([]byte, job.size), 0600); err != nil {
				t.Fatal(err)
			}
		}
	}
	entry := func(name, file string) string { return filepath.Join(cargoCachePath(root), "p", name, file) }
	outside := filepath.Join(root, "outside")
	for _, file := range []struct {
		from, to string
		size     int
	}{
		{entry("active", "shared"), entry("closed-one", "shared"), 32},
		{entry("closed-one", "reclaim"), entry("closed-two", "reclaim"), 12},
		{outside, entry("closed-two", "external"), 16},
	} {
		if err := os.WriteFile(file.from, make([]byte, file.size), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Link(file.from, file.to); err != nil {
			t.Fatal(err)
		}
	}
	probe := func() diskStatus { return diskStatus{free: 100, minimum: 10} }
	if err := coordinateCacheScan(t.Context(), root, 1, false, probe, trimCaches); err != nil {
		t.Fatal(err)
	}
	var stamp cacheScanStamp
	if err := json.Unmarshal(cliOutput(t, 0, nil, f.cx, "host", "local", "--cache"), &stamp); err != nil {
		t.Fatal(err)
	}
	want := cacheObjectMeasurement{UniqueBytes: 72, ProtectedBytes: 44, ReclaimableBytes: 12, ReclaimedBytes: 12}
	m := stamp.Measurement
	if stamp.Status != "complete" || stamp.PinnedBytes != 44 || m == nil || m.Objects == nil {
		t.Fatalf("shared cache measurement: %+v, %+v", stamp, m)
	}
	got := *m.Objects
	if got.AllocatedBytes != nil && *got.AllocatedBytes > m.AllocatedCategoryBytes["cargo-target"] {
		t.Fatalf("allocated hard links were not deduplicated: objects %+v, categories %+v", got, m.AllocatedCategoryBytes)
	}
	got.AllocatedBytes = nil
	if got != want {
		t.Fatalf("shared cache measurement: %+v, %+v", stamp, m)
	}
	if len(m.RunPins) != 2 || m.RunPins[0].Reason != "runner" || m.RunPins[1].Reason != "resumable" ||
		len(m.ReleasedPins) != 2 || m.ReleasedPins[0].Job != "p/closed-one" || m.ReleasedPins[1].Job != "p/closed-two" {
		t.Fatalf("pin attribution: active=%+v released=%+v", m.RunPins, m.ReleasedPins)
	}
	for _, path := range []string{entry("active", "shared"), entry("resumable", "private"), outside} {
		if _, err := os.Stat(path); err != nil {
			t.Errorf("protected file %s: %v", path, err)
		}
	}
	for _, path := range []string{entry("closed-one", "shared"), entry("closed-two", "reclaim")} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Errorf("released path %s: %v", path, err)
		}
	}
	_, diag := cliStreams(t, 0, nil, f.cx, "ls", "--all", "--brief")
	if !strings.Contains(diag, "44 protected bytes, 12 reclaimable bytes before maintenance, 2 released terminal run pins") {
		t.Fatalf("batch cache warning: %s", diag)
	}
}

func TestCargoTargetInventoryKeepsUnmanagedTreesOutOfEviction(t *testing.T) {
	root := t.TempDir()
	for _, name := range []string{"owned", "old-device", "changed-nonce"} {
		prepareCacheFixture(t, root, "p", name)
	}
	record := cacheRecord(root, filepath.Join("cargo-target", "p", "old-device"))
	var registration cacheIdentity
	if err := readJSON(record, &registration); err != nil {
		t.Fatal(err)
	}
	registration.Directory = "different-device"
	if err := writeJSON(record, registration); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(record)
	if err != nil {
		t.Fatal(err)
	}
	base := filepath.Join(cargoCachePath(root), "p")
	if err = os.WriteFile(filepath.Join(base, "changed-nonce", cacheIdentityFile), []byte("replacement"), 0600); err != nil {
		t.Fatal(err)
	}
	sizes := map[string]int{"owned": 4, "old-device": 20, "debug": 6, "release": 8, "foreign": 12, "changed-nonce": 10}
	for name, size := range sizes {
		dir := filepath.Join(base, name)
		if err = os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(dir, "artifact"), make([]byte, size), 0600); err != nil {
			t.Fatal(err)
		}
	}
	probe := func() diskStatus { return diskStatus{free: 100, minimum: 10} }
	if err = coordinateCacheScan(t.Context(), root, 0, false, probe, trimCaches); err != nil {
		t.Fatal(err)
	}
	var stamp cacheScanStamp
	if err = readJSON(cacheScanPath(root), &stamp); err != nil {
		t.Fatal(err)
	}
	m := stamp.Measurement
	if m == nil || m.Objects == nil || m.CargoTarget == nil {
		t.Fatalf("missing Cargo inventory: %+v", stamp)
	}
	if m.CategoryBytes["cargo-target"] != 60 || m.Objects.UniqueBytes != 4 || m.Objects.ReclaimedBytes != 4 {
		t.Fatalf("inventory changed the automatic cache budget: %+v", m)
	}
	report := m.CargoTarget
	if report.Partial || report.Registered.Bytes != 4 || len(report.Entries) != 5 {
		t.Fatalf("unexpected Cargo inventory: %+v", report)
	}
	for reason, bytes := range map[string]uint64{"identity_mismatch": 20, "legacy_layout": 14, "unregistered": 12, "nonce_mismatch": 10} {
		if got := report.Unmanaged[reason].Bytes; got != bytes {
			t.Errorf("%s: measured %d bytes, want %d", reason, got, bytes)
		}
	}
	for name := range sizes {
		_, statErr := os.Stat(filepath.Join(base, name, "artifact"))
		if name == "owned" && !os.IsNotExist(statErr) || name != "owned" && statErr != nil {
			t.Errorf("%s: unexpected artifact state %v", name, statErr)
		}
	}
	if after, readErr := os.ReadFile(record); readErr != nil || string(before) != string(after) {
		t.Fatalf("inventory modified the stale registration: %v", readErr)
	}
}

func TestGoBuildPartitionRotationKeepsLiveCache(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	guard, err := lockCachePublication(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	closeBestEffort(guard)
	if err = prepareCacheEntry(root, legacyGoBuild); err != nil {
		t.Fatal(err)
	}
	legacy := filepath.Join(root, "cache", legacyGoBuild, "object")
	if err = os.WriteFile(legacy, make([]byte, 32), 0600); err != nil {
		t.Fatal(err)
	}
	pid, start := os.Getpid(), processStart(os.Getpid())
	oldPin := filepath.Join(cachePins(root), "pre-upgrade")
	if err = writeJSON(oldPin, cachePin{PID: pid, Started: start}); err != nil {
		t.Fatal(err)
	}
	oldLease, err := shareCache(filepath.Join(packageCachePath(root), ".lease"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeBestEffort(oldLease) })
	startJob := func(id string, size int) (*runner, string) {
		t.Helper()
		r := &runner{ctx: ctx, root: root, s: status{Project: "p", Job: id, PID: pid, RunnerStart: start},
			c: config{Dir: t.TempDir(), RunID: id, Env: map[string]string{cargoTargetEnv: t.TempDir()}}}
		if prepareErr := r.prepareCaches(); prepareErr != nil {
			t.Fatal(prepareErr)
		}
		t.Cleanup(func() {
			if r.c.cacheUse != nil {
				r.releaseCaches()
			}
		})
		dir := filepath.Join(root, "cache", goBuildPartitions, r.c.cacheUse.goBuild.Partition)
		path := filepath.Join(dir, "object")
		if writeErr := os.WriteFile(path, make([]byte, size), 0600); writeErr != nil {
			t.Fatal(writeErr)
		}
		return r, path
	}
	probe := func() diskStatus { return diskStatus{free: 100, minimum: 10} }
	maintain := func() *cacheObjectMeasurement {
		t.Helper()
		disk, scanErr := trimCaches(ctx, root, 20, probe)
		if scanErr != nil || disk.cacheMeasurement == nil || disk.cacheMeasurement.Objects == nil {
			t.Fatalf("cache scan = %+v (%v)", disk, scanErr)
		}
		return disk.cacheMeasurement.Objects
	}
	first, firstFile := startJob("first", 24)
	if m := maintain(); m.ProtectedBytes != 56 || m.ReclaimedBytes != 0 {
		t.Fatalf("pressure revoked a live partition: %+v", m)
	}
	second, secondFile := startJob("second", 8)
	if second.c.cacheUse.goBuild.Partition == first.c.cacheUse.goBuild.Partition {
		t.Fatal("new job joined the oversized live partition")
	}
	// A rollback using the same run ID rewrites the old process pin without
	// the new fields. The original partition must still be protected.
	if err = writeJSON(first.c.cacheUse.path, cachePin{PID: pid, Started: start}); err != nil {
		t.Fatal(err)
	}
	if m := maintain(); m.ProtectedBytes != 64 || m.ReclaimedBytes != 0 {
		t.Fatalf("old runner rewrite lost the original partition: %+v", m)
	}
	first.releaseCaches()
	first.c.cacheUse = nil
	if m := maintain(); m.ProtectedBytes != 40 || m.ReclaimedBytes != 24 {
		t.Fatalf("old background pin affected the cold new partition: %+v", m)
	}
	if _, err = os.Stat(firstFile); !os.IsNotExist(err) {
		t.Fatalf("unused first partition left behind: %v", err)
	}
	// Keep using the original package lease across binary versions. It
	// protects the legacy directory until the last inheritor exits.
	closeBestEffort(oldLease)
	if err = os.Remove(oldPin); err != nil {
		t.Fatal(err)
	}
	if m := maintain(); m.ProtectedBytes != 40 || m.ReclaimedBytes != 0 {
		t.Fatalf("the original package lease stopped protecting the legacy tree: %+v", m)
	}
	if _, err = os.Stat(secondFile); err != nil {
		t.Fatalf("live successor cache damaged: %v", err)
	}
	second.releaseCaches()
	second.c.cacheUse = nil
	if m := maintain(); m.ProtectedBytes != 0 || m.ReclaimedBytes != 32 {
		t.Fatalf("legacy cache did not retire once the package lease was released: %+v", m)
	}
	if _, err = os.Stat(legacy); !os.IsNotExist(err) {
		t.Fatalf("released legacy cache left behind: %v", err)
	}
	if _, err = os.Stat(secondFile); err != nil {
		t.Fatalf("maintenance did not keep the warm successor: %v", err)
	}
}

func TestLiveGoBuildCacheDropsStaleEntries(t *testing.T) {
	ctx, root := t.Context(), t.TempDir()
	r := &runner{ctx: ctx, root: root, s: status{Project: "p", Job: "live", PID: os.Getpid(), RunnerStart: processStart(os.Getpid())},
		c: config{Dir: t.TempDir(), RunID: "live", Env: map[string]string{cargoTargetEnv: t.TempDir()}}}
	if err := r.prepareCaches(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.releaseCaches)
	partition := filepath.Join(root, "cache", goBuildPartitions, r.c.cacheUse.goBuild.Partition)
	now := time.Now()
	add := func(name string, age time.Duration) string {
		t.Helper()
		path := filepath.Join(partition, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, make([]byte, 16), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, now.Add(-age), now.Add(-age)); err != nil {
			t.Fatal(err)
		}
		return path
	}
	stale := []string{add("00/old-a", 2*goBuildEntryAge), add("ff/old-d", 2*goBuildEntryAge)}
	kept := []string{add("00/new-d", time.Hour), add("trim.txt", 2*goBuildEntryAge), add("00/other", 2*goBuildEntryAge)}
	probe := func() diskStatus { return diskStatus{free: 100, minimum: 10} }
	scan := func(limit uint64) *cacheObjectMeasurement {
		t.Helper()
		disk, err := trimCaches(ctx, root, limit, probe)
		if err != nil || disk.cacheMeasurement == nil {
			t.Fatalf("cache scan = %+v (%v)", disk, err)
		}
		return disk.cacheMeasurement.Objects
	}
	if m := scan(1000); m.UniqueBytes != 80 || m.ReclaimedBytes != 0 {
		t.Fatalf("a cache within budget was trimmed: %+v", m)
	}
	if m := scan(60); m.UniqueBytes != 80 || m.ReclaimedBytes != 32 || m.ProtectedBytes != 48 {
		t.Fatalf("trimmed live cache: %+v", m)
	}
	for _, path := range stale {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("stale entry %s remains: %v", path, err)
		}
	}
	for _, path := range kept {
		if _, err := os.Stat(path); err != nil {
			t.Fatal(err)
		}
	}
}

func TestIdleResumableJobReleasesCachePin(t *testing.T) {
	root := t.TempDir()
	for _, tc := range []struct {
		idle time.Duration
		want string
	}{{time.Hour, "resumable"}, {idleCachePinAge + time.Hour, "terminal"}} {
		dir := filepath.Join(root, "p", "idle")
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
		s := status{Project: "p", Job: "idle", RunID: "run", State: "waiting", LastEvent: time.Now().Add(-tc.idle)}
		if err := writeFixtureStatus(dir, s); err != nil {
			t.Fatal(err)
		}
		if got := cachePinState(root, "p/idle", "run"); got != tc.want {
			t.Fatalf("idle %s: %s, want %s", tc.idle, got, tc.want)
		}
	}
}

func TestPeriodicCacheScanWaitsInProportionToItsDuration(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "stamp.json")
	for _, tc := range []struct {
		name     string
		disk     diskStatus
		duration time.Duration
		wait     time.Duration
		afterRun bool
	}{
		{"short scan", diskStatus{}, 0, diskRecoveryInterval, false},
		{"long scan", diskStatus{}, time.Minute, 20 * time.Minute, false},
		{"long scan, low disk", diskStatus{free: 1, minimum: 2}, time.Minute, time.Minute, false},
		{"after a job", diskStatus{}, time.Minute, 3 * time.Minute, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			finished := time.Date(2026, 12, 22, 1, 0, 0, 0, time.UTC)
			for _, step := range []struct {
				after time.Duration
				scans int
			}{{tc.wait - time.Second, 0}, {tc.wait, 1}} {
				stamp := cacheScanStamp{Started: finished.Add(-tc.duration), Finished: finished, Limit: 1, Minimum: tc.disk.minimum, Pressure: tc.disk.belowMinimum()}
				if err := writeJSON(path, stamp); err != nil {
					t.Fatal(err)
				}
				clock := timeshim.NewFake(finished.Add(step.after))
				scans := 0
				trim := func(context.Context, string, uint64, func() diskStatus) (diskStatus, error) {
					scans++
					return tc.disk, nil
				}
				if _, err := scanCaches(clockContext(t.Context(), clock), root, path, 1, tc.afterRun, clock.Now(), func() diskStatus { return tc.disk }, trim); err != nil {
					t.Fatal(err)
				}
				if scans != step.scans {
					t.Errorf("%s after the last scan: %d scans, want %d", step.after, scans, step.scans)
				}
			}
		})
	}
}

func TestStartCacheMaintenance(t *testing.T) {
	f := newControllerFixture(t)
	root := filepath.Join(f.home, "state")
	program := filepath.Join(f.home, "psmux")
	calls := filepath.Join(f.home, "psmux-calls")
	writeCredentialFixture(t, program, `#!/bin/sh
echo "$*" > "`+calls+`"
while test "$1" != --; do shift; done
shift
exec "$@"
`, 0700)
	window := &muxWindow{Program: program, Socket: "socket", Session: "work", Name: "cx-job"}
	if err := startCacheMaintenance(t.Context(), window, root); err != nil {
		t.Fatal(err)
	}
	var scan cacheScanStamp
	if err := readJSON(cacheScanPath(root), &scan); err != nil || scan.Status != "complete" {
		t.Fatalf("no complete cache scan: %+v, %v", scan, err)
	}
	// Closing the job's window must not end the scan.
	call, err := os.ReadFile(calls)
	if err != nil || !strings.HasPrefix(string(call), "-L socket new-window -d -t work -n cx-cache-") {
		t.Fatalf("unexpected psmux call: %s, %v", call, err)
	}
}
