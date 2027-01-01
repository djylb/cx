package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/djylb/timeshim"
)

type diskStatus struct {
	err                 error
	free                uint64
	minimum             uint64
	total               uint64
	cacheMeasurement    *cacheMeasurement
	cacheScanIncomplete bool
}

func (h *hostConfig) diskStatus(path string) diskStatus {
	free, total, err := diskSpace(path)
	return diskStatus{free: free, minimum: h.minFreeBytes(total), total: total, err: err}
}

func (d diskStatus) belowMinimum() bool {
	return d.err == nil && d.free < d.minimum
}

// admittedDiskFloor is the free space cx admit cannot waive.
var admittedDiskFloor uint64 = 5_000_000_000

// queueReason reports why the disk holds a job back. A job started with cx admit
// only needs admittedDiskFloor, or min_free_bytes if that is lower.
func (d diskStatus) queueReason(admitted bool) string {
	switch {
	case d.err != nil:
		return "disk free space unavailable"
	case admitted && d.free < min(d.minimum, admittedDiskFloor):
		return fmt.Sprintf("disk free space %d bytes below the %d bytes required even with cx admit", d.free, min(d.minimum, admittedDiskFloor))
	case !admitted && d.belowMinimum():
		return "disk free space below min_free_bytes"
	default:
		return ""
	}
}

func addDiskStatus(f fields, path string, host *hostConfig) {
	d := host.diskStatus(diskPath(path))
	addCacheWarning(f, path, host.cacheMaxBytes(d.total))
	switch {
	case d.err != nil:
		f["disk_warning"] = fmt.Sprintf("disk free space unavailable: %v", d.err)
	default:
		f["disk_free_bytes"] = d.free
		if d.belowMinimum() {
			f["disk_warning"] = fmt.Sprintf("disk free space %d bytes below min_free_bytes %d", d.free, d.minimum)
		}
	}
}

func addCacheWarning(f fields, root string, limit uint64) {
	var stamp cacheScanStamp
	if err := readJSON(cacheScanPath(root), &stamp); err == nil && stamp.PinnedBytes > limit {
		when := "at last scan"
		if !stamp.Finished.IsZero() {
			when = "at last scan " + stamp.Finished.UTC().Format(time.RFC3339)
		}
		if stamp.Status == "partial" || stamp.Status == "failed" {
			when = "from an earlier scan"
			if stamp.Measurement != nil {
				when = "at " + stamp.Measurement.AsOf.UTC().Format(time.RFC3339Nano)
			}
		}
		f["cache_warning"] = fmt.Sprintf("pinned cache exceeds cache_max_bytes (%d > %d bytes %s)", stamp.PinnedBytes, limit, when)
		if m := stamp.Measurement; m != nil && m.Objects != nil {
			f["cache_warning"] = fmt.Sprintf("%s; %d protected bytes, %d reclaimable bytes before maintenance, %d released terminal run pins",
				f["cache_warning"], m.Objects.ProtectedBytes, m.Objects.ReclaimableBytes, len(m.ReleasedPins)+m.OmittedReleasedPins)
		}
	}
}

func cacheScanPath(root string) string {
	return filepath.Join(cargoCachePath(root), ".leases", ".last-scan")
}

func cargoCachePath(root string) string {
	return filepath.Join(root, "cache", "cargo-target")
}

func packageCachePath(root string) string {
	return filepath.Join(root, "cache", "packages")
}

const cargoTargetEnv = "CARGO_TARGET_DIR"

func isCargoTargetEnv(name string) bool {
	return name == cargoTargetEnv || runtime.GOOS == "windows" && strings.EqualFold(name, cargoTargetEnv)
}

func cargoRepository(root, source string) (string, error) {
	if workspace, err := filepath.EvalSymlinks(filepath.Join(root, ".work")); err == nil {
		rel, err := filepath.Rel(workspace, source)
		if err == nil && filepath.IsLocal(rel) {
			parts := strings.SplitN(filepath.ToSlash(rel), "/", 5)
			// Use the checkout's owning job, which can differ from the runner's
			// job on a fork or when an existing checkout is used in place.
			for n := 1; n <= 2 && len(parts) > n+2; n++ {
				if parts[n] != "work" || parts[n+1] != "tree" {
					continue
				}
				job := filepath.Join(workspace, filepath.Join(parts[:n]...))
				var m Manifest
				err := readJSON(filepath.Join(job, "input", "manifest.json"), &m)
				if os.IsNotExist(err) {
					continue
				}
				if err != nil {
					return "", err
				}
				if err := m.validate(); err != nil {
					return "", err
				}
				tree := filepath.Join(job, "work", "tree")
				for _, repo := range m.Repositories {
					if snapWithin(filepath.Join(tree, repo.Path), source) {
						if len(m.Repositories) == 1 {
							return filepath.Base(repo.Path), nil
						}
						return repo.RepoID, nil
					}
				}
			}
		}
	}
	// An in-place job can start below the root of an ordinary or linked
	// Git checkout. Plain directory jobs use the source directory's name.
	for dir := source; filepath.IsAbs(dir); dir = filepath.Dir(dir) {
		git := filepath.Join(dir, ".git")
		if info, err := os.Stat(git); err == nil {
			if info.Mode().IsRegular() {
				return filepath.Base(dir), nil
			}
			if head, err := os.Stat(filepath.Join(git, "HEAD")); err == nil && head.Mode().IsRegular() {
				return filepath.Base(dir), nil
			}
		}
		if dir == filepath.Dir(dir) {
			break
		}
	}
	return filepath.Base(source), nil
}

func cargoCacheKey(project, job, repo string) string {
	if project == "" {
		project = ".job-" + job
	}
	if runtime.GOOS == "windows" {
		project, repo = strings.ToLower(project), strings.ToLower(repo)
	}
	if !snapPath(repo) || filepath.Base(repo) != repo || strings.HasPrefix(repo, ".repo-") {
		repo = ".repo-" + snapSum([]byte(repo))
	}
	return project + "/" + repo
}

func cargoTargetLease(root, key string) string {
	return filepath.Join(cargoCachePath(root), ".leases", ".target-"+snapSum([]byte(key)))
}

const (
	goModuleCacheDir     = "go-mod"
	legacyGoBuild        = "packages/go-build"
	goBuildPartitions    = "packages/go-build-partitions"
	allGoBuildPartitions = "*"
)

var packageCaches = []struct {
	dir  string
	keys []string
}{
	{dir: "npm", keys: []string{"npm_config_cache"}},
	{dir: "pnpm", keys: []string{"PNPM_STORE_DIR", "npm_config_store_dir"}},
	{dir: "yarn", keys: []string{"YARN_CACHE_FOLDER"}},
	{dir: "pip", keys: []string{"PIP_CACHE_DIR"}},
	{dir: "cargo", keys: []string{"CARGO_HOME"}},
	{dir: goModuleCacheDir, keys: []string{"GOMODCACHE"}},
	// The checksum database state lives under GOPATH/pkg/sumdb.
	{dir: "go-path", keys: []string{"GOPATH"}},
	{dir: "staticcheck", keys: []string{"STATICCHECK_CACHE"}},
	{dir: "golangci-lint", keys: []string{"GOLANGCI_LINT_CACHE"}},
}

// Only manage real directories within the state root.
func ensureCacheDir(path string) error {
	if err := os.Mkdir(path, 0700); err != nil && !os.IsExist(err) {
		return err
	}
	info, err := os.Lstat(path)
	if err == nil && !cacheDirectory(info) {
		return fmt.Errorf("expected a cache directory at %s", path)
	}
	return err
}

const (
	// Existing runners publish entries and acquire leases under this name.
	cachePublishLock = ".maintenance"
	cacheScanLock    = ".scan"
)

func lockCachePublication(ctx context.Context, root string) (*os.File, error) {
	path, err := cacheLockPath(root, cachePublishLock)
	if err != nil {
		return nil, err
	}
	return transferLock(ctx, path)
}

func cacheLockPath(root, name string) (string, error) {
	targets := cargoCachePath(root)
	for _, path := range []string{filepath.Dir(targets), targets, filepath.Join(targets, ".leases"), packageCachePath(root), cacheRecords(root), cachePins(root)} {
		if err := ensureCacheDir(path); err != nil {
			return "", err
		}
	}
	return filepath.Join(targets, ".leases", name), nil
}

const (
	jobTempDir = "tmp"
	// Names the job's directory under the host's temp_dir. A file rather than a
	// link, because creating links on Windows needs a privilege jobs lack.
	jobTempRecord  = "tmp.json"
	hostTempPrefix = "cx-tmp-"
)

// jobTempPath returns the job's temporary directory: the recorded one under the
// host's temp_dir, or tmp in the job directory. It does not create it.
func jobTempPath(dir string) (string, error) {
	record := filepath.Join(dir, jobTempRecord)
	var path string
	if err := readJSON(record, &path); os.IsNotExist(err) {
		return filepath.Join(dir, jobTempDir), nil
	} else if err != nil {
		return "", err
	}
	if !filepath.IsAbs(path) || !strings.HasPrefix(filepath.Base(path), hostTempPrefix) {
		return "", fmt.Errorf("unexpected temporary directory in %s", record)
	}
	return path, nil
}

// ensureJobTemp creates the job's temporary directory, under the host's temp_dir
// when one is configured. A directory the job already has stays in use.
func ensureJobTemp(root, dir string) (string, error) {
	local := filepath.Join(dir, jobTempDir)
	tmp, err := jobTempPath(dir)
	if err != nil {
		return "", err
	}
	if _, err = os.Lstat(local); tmp != local || err == nil {
		return tmp, ensureCacheDir(tmp)
	}
	host, err := readHostConfig(root)
	if err != nil {
		return "", err
	}
	if host.TempDir == "" {
		return local, ensureCacheDir(local)
	}
	if err = os.MkdirAll(host.TempDir, 0700); err != nil {
		return "", err
	}
	base, err := filepath.EvalSymlinks(host.TempDir)
	if err != nil {
		return "", err
	}
	tmp = filepath.Join(base, hostTempPrefix+rand.Text())
	if err = os.Mkdir(tmp, 0700); err != nil {
		return "", err
	}
	record, err := snapJSON(tmp)
	if err == nil {
		err = snapImmutable(filepath.Join(dir, jobTempRecord), record)
	}
	if err != nil {
		return "", errors.Join(err, os.Remove(tmp))
	}
	return tmp, nil
}

func (r *runner) prepareJobTemp() error {
	tmp, err := ensureJobTemp(r.root, r.dir)
	if err != nil {
		return err
	}
	r.c.Roots = append(r.c.Roots, tmp)
	r.c.localEnv = append(r.c.localEnv, "TMPDIR="+tmp, "GOTMPDIR="+tmp)
	if runtime.GOOS == "windows" {
		r.c.localEnv = append(r.c.localEnv, "TEMP="+tmp, "TMP="+tmp)
	}
	return nil
}

func removeJobTemp(ctx context.Context, path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !cacheDirectory(info) {
		return nil
	}
	tmp, err := jobTempPath(path)
	if err != nil {
		return err
	}
	if err = removeTempTree(ctx, filepath.Dir(tmp), filepath.Base(tmp)); err != nil && !os.IsNotExist(err) {
		return err
	}
	// The record goes last, so a failed removal can be retried.
	if err = os.Remove(filepath.Join(path, jobTempRecord)); os.IsNotExist(err) {
		return nil
	}
	return err
}

func removeTempTree(ctx context.Context, parent, name string) error {
	dir, err := os.OpenRoot(parent)
	if err != nil {
		return err
	}
	defer closeBestEffort(dir)
	mount, err := rootedMount(dir, ".", cacheMountID)
	if err != nil {
		return err
	}
	return removeCacheTree(ctx, dir, name, "", mount, cacheMountID, true)
}

// cacheMaintenanceReason is a short wait that ends by itself. Listings show it,
// but waits do not report it as an admission block.
const cacheMaintenanceReason = "waiting for cache maintenance"

func (r *runner) lockCachePublication() (*os.File, error) {
	path, err := cacheLockPath(r.root, cachePublishLock)
	if err != nil {
		return nil, err
	}
	lock, err := lockUntilFor(r.ctx, path, slotQueueGrace)
	if !errors.Is(err, context.DeadlineExceeded) || r.ctx.Err() != nil {
		return lock, err
	}

	previous := r.s.State
	r.s.State = "queued"
	if err = r.setQueueReason(cacheMaintenanceReason); err != nil {
		return nil, err
	}
	lock, err = transferLock(r.ctx, path)
	r.s.State = previous
	if err != nil {
		return nil, err // failStart publishes the terminal state and clears the reason.
	}
	if err = r.setQueueReason(""); err != nil {
		closeBestEffort(lock)
		return nil, err
	}
	return lock, nil
}

func (r *runner) prepareCaches() error {
	var key, target string
	cargoTargetSupplied := false
	for name := range r.c.Env {
		if isCargoTargetEnv(name) {
			cargoTargetSupplied = true
			break
		}
	}
	if !cargoTargetSupplied {
		repo, err := cargoRepository(r.root, r.c.Dir)
		if err != nil {
			return err
		}
		key = cargoCacheKey(r.s.Project, r.s.Job, repo)
		target = filepath.Join(cargoCachePath(r.root), key)
	}
	guard, err := r.lockCachePublication()
	if err != nil {
		return err
	}
	defer closeBestEffort(guard)

	if key != "" {
		if err = ensureCacheDir(filepath.Dir(target)); err != nil {
			return err
		}
		if err = prepareCacheEntry(r.root, filepath.Join("cargo-target", key)); err != nil {
			return err
		}
		if err = touchCache(target); err != nil {
			return err
		}
	}
	packages := packageCachePath(r.root)
	for _, cache := range packageCaches {
		path := filepath.Join(packages, cache.dir)
		if cache.dir == "cargo" {
			err = ensureCacheDir(path)
		} else {
			err = prepareCacheEntry(r.root, filepath.Join("packages", cache.dir))
		}
		if err != nil {
			return err
		}
		r.c.Roots = append(r.c.Roots, path)
		for _, key := range cache.keys {
			if _, supplied := r.c.Env[key]; !supplied {
				r.c.localEnv = append(r.c.localEnv, key+"="+path)
			}
		}
	}
	// Cargo keeps package-cache locks beside registry, so its entire home is
	// a writable root. Eviction has a narrower scope than that writable root.
	for _, group := range cargoDownloads {
		parent := filepath.Join("packages", "cargo", group.dir)
		if err = ensureCacheDir(filepath.Join(r.root, "cache", parent)); err != nil {
			return err
		}
		for _, name := range group.children {
			if err = prepareCacheEntry(r.root, filepath.Join(parent, name)); err != nil {
				return err
			}
		}
	}

	use := &cacheUse{}
	defer func() {
		if r.c.cacheUse != use {
			closeCacheLeases(use.leases)
		}
	}()
	if key != "" {
		if err = use.share(cargoTargetLease(r.root, key)); err != nil {
			return err
		}
	}
	if err = use.share(filepath.Join(packages, ".lease")); err != nil {
		return err
	}
	if r.c.RunID != "" {
		use.path, err = jobPath(cachePins(r.root), r.c.RunID)
		if err != nil {
			return err
		}
		// A resume may share its run ID with surviving children. Keep the
		// still-live process groups recorded by its previous runner.
		readErr := readJSON(use.path, &use.pin)
		if readErr != nil && !os.IsNotExist(readErr) {
			return readErr
		}
		use.goBuild, err = readGoBuildPin(r.root, r.c.RunID, use.pin)
		if err != nil {
			return err
		}
		if os.IsNotExist(readErr) {
			use.goBuild.Legacy = false
		}
	}
	if err = r.prepareGoBuildCache(use); err != nil {
		return err
	}
	use.pin.Job = waitJobID(r.s.Project, r.s.Job)
	use.pin.Target, use.pin.PID, use.pin.Started = key, r.s.PID, r.s.RunnerStart
	if use.path != "" {
		// Register before launching a child. Unlike a runner handle, this
		// record survives a runner crash and an ordinary foreground exit.
		if err = writeJSON(goBuildPinPath(r.root, r.c.RunID), use.goBuild); err != nil {
			return err
		}
		use.pin.GoBuildPartitioned = true
		if err = writeJSON(use.path, use.pin); err != nil {
			return err
		}
	}
	r.c.cacheUse = use
	if cargoTargetSupplied {
		// Profile environment entries are applied after config.Env.
		r.c.localEnv = slices.DeleteFunc(r.c.localEnv, func(entry string) bool {
			name, _, _ := strings.Cut(entry, "=")
			return isCargoTargetEnv(name)
		})
	} else {
		if r.c.Env == nil {
			r.c.Env = map[string]string{}
		}
		r.c.Env[cargoTargetEnv] = target
		r.c.Roots = append(r.c.Roots, target)
	}
	return nil
}

func goBuildPartition(root string) (string, error) {
	var name string
	err := readJSON(filepath.Join(cacheRecords(root), "go-build-current.json"), &name)
	if os.IsNotExist(err) {
		return "", nil
	}
	if err == nil {
		_, err = jobPath("", name)
	}
	return name, err
}

func newGoBuildPartition(root string) (string, error) {
	name := rand.Text()
	if err := ensureCacheDir(filepath.Join(root, "cache", goBuildPartitions)); err != nil {
		return "", err
	}
	if err := prepareCacheEntry(root, filepath.Join(goBuildPartitions, name)); err != nil {
		return "", err
	}
	return name, writeJSON(filepath.Join(cacheRecords(root), "go-build-current.json"), name)
}

func goBuildLease(root, name string) string {
	return filepath.Join(cacheRecords(root), "go-build-"+name+".lease")
}

type goBuildPin struct {
	Partition string `json:"partition"`
	Legacy    bool   `json:"legacy,omitempty"`
}

func goBuildPinPath(root, run string) string {
	// Old runners skip this entry and can rewrite their main pin without
	// forgetting an inherited partition or making it eligible for eviction.
	return filepath.Join(cachePins(root), ".go-build-"+run)
}

func readGoBuildPin(root, run string, pin cachePin) (goBuildPin, error) {
	var use goBuildPin
	err := readJSON(goBuildPinPath(root, run), &use)
	if os.IsNotExist(err) && !pin.GoBuildPartitioned {
		return goBuildPin{Legacy: true}, nil
	}
	if err != nil {
		return use, err
	}
	if use.Partition != allGoBuildPartitions {
		if _, err = jobPath("", use.Partition); err != nil {
			return use, err
		}
	}
	use.Legacy = use.Legacy || !pin.GoBuildPartitioned
	return use, nil
}

func (r *runner) prepareGoBuildCache(use *cacheUse) error {
	for key := range r.c.Env {
		if key == "GOCACHE" || runtime.GOOS == "windows" && strings.EqualFold(key, "GOCACHE") {
			// An explicit path may point into a managed cache, including
			// through an alias that the runner cannot resolve here.
			use.goBuild.Partition = allGoBuildPartitions
			return nil
		}
	}
	name := use.goBuild.Partition
	if name == "" || name == allGoBuildPartitions {
		var err error
		name, err = goBuildPartition(r.root)
		if err != nil {
			return err
		}
		if name == "" {
			name, err = newGoBuildPartition(r.root)
			if err != nil {
				return err
			}
		}
	}
	rel, err := jobPath(goBuildPartitions, name)
	if err != nil {
		return err
	}
	path := filepath.Join(r.root, "cache", rel)
	if _, err = os.Lstat(path); os.IsNotExist(err) {
		name, err = newGoBuildPartition(r.root)
		path = filepath.Join(r.root, "cache", goBuildPartitions, name)
	}
	if err != nil {
		return err
	}
	if err = ensureCacheDir(path); err != nil {
		return err
	}
	if err = touchCache(path); err != nil {
		return err
	}
	if err = use.share(goBuildLease(r.root, name)); err != nil {
		return err
	}
	use.goBuild.Partition = name
	r.c.Roots = append(r.c.Roots, path)
	r.c.localEnv = append(r.c.localEnv, "GOCACHE="+path)
	return nil
}

func (use *cacheUse) share(path string) error {
	lease, err := shareCache(path)
	if err == nil {
		use.leases = append(use.leases, lease)
	}
	return err
}

func closeCacheLeases(leases []*os.File) {
	for _, lease := range leases {
		closeBestEffort(lease)
	}
}

func shareCache(path string) (*os.File, error) {
	lease, err := lockFile(path, os.O_CREATE, trySharedLock)
	if err == nil && lease == nil {
		err = fmt.Errorf("cache lease unavailable at %s", path)
	}
	return lease, err
}

func touchCache(path string) error {
	now := time.Now()
	return os.Chtimes(path, now, now)
}

func (r *runner) releaseCaches() {
	if use := r.c.cacheUse; use != nil {
		if use.pin.Target != "" {
			_ = touchCache(filepath.Join(cargoCachePath(r.root), use.pin.Target))
		}
		if path, err := jobPath(filepath.Join(r.root, "cache", goBuildPartitions), use.goBuild.Partition); err == nil {
			_ = touchCache(path)
		}
		if use.path != "" {
			state := cachePinState(r.root, use.pin.Job, r.c.RunID)
			if (state == "" || state == "terminal") && cacheRunProtection(r.c.RunID, use.pin.Groups) == "" {
				removeBestEffort(use.path)
				removeBestEffort(goBuildPinPath(r.root, r.c.RunID))
			}
		}
		closeCacheLeases(use.leases)
	}
}

func cacheRecords(root string) string { return filepath.Join(root, "cache", ".entries") }
func cachePins(root string) string    { return filepath.Join(root, "cache", ".users") }

const cacheIdentityFile = ".cx-cache-id"

var cargoDownloads = []struct {
	dir      string
	children []string
}{
	{"registry", []string{"cache", "index", "src"}},
	{"git", []string{"db", "checkouts"}},
}

func cacheRecord(root, rel string) string {
	return filepath.Join(cacheRecords(root), snapSum([]byte(filepath.ToSlash(rel))))
}

type cacheIdentity struct {
	Directory string `json:"directory"`
	Nonce     string `json:"nonce"`
}

func prepareCacheEntry(root, rel string) (err error) {
	path := filepath.Join(root, "cache", rel)
	if err = os.Mkdir(path, 0700); err != nil {
		if os.IsExist(err) {
			// Pre-existing directories are available to tools but are never
			// adopted for eviction. A replacement cannot inherit registration.
			return ensureCacheDir(path)
		}
		return err
	}
	defer func() {
		if err != nil {
			removeBestEffort(filepath.Join(path, cacheIdentityFile))
			removeBestEffort(path)
		}
	}()
	key, err := jobDirectoryKey(path)
	if err != nil {
		return err
	}
	nonce := rand.Text()
	if err = writeJobBytes(filepath.Join(path, cacheIdentityFile), []byte(nonce)); err != nil {
		return err
	}
	return writeJSON(cacheRecord(root, rel), cacheIdentity{Directory: key, Nonce: nonce})
}

type cachePin struct {
	Job                string `json:"job,omitempty"`
	Target             string `json:"target"`
	Groups             []int  `json:"groups,omitempty"`
	PID                int    `json:"pid"`
	Started            uint64 `json:"started"`
	GoBuildPartitioned bool   `json:"go_build_partitioned,omitempty"`
}

type cacheUse struct {
	path    string
	leases  []*os.File
	pin     cachePin
	goBuild goBuildPin
}

func (c *config) startCachedCommand(cmd *exec.Cmd) (commandTree, error) {
	return c.startScopedCommand(cmd, true)
}

func (c *config) startScopedCommand(cmd *exec.Cmd, named bool) (commandTree, error) {
	id := ""
	if named {
		id = c.RunID
	}
	tree, err := startCommand(cmd, id)
	if err != nil {
		return tree, err
	}
	if use := c.cacheUse; use != nil && use.path != "" {
		group := cacheProcessGroup(cmd)
		if group != 0 && !slices.Contains(use.pin.Groups, group) {
			use.pin.Groups = append(use.pin.Groups, group)
			if err := writeJSON(use.path, use.pin); err != nil {
				killTree(cmd)
				err = errors.Join(err, waitProcess(cmd, 5*time.Second, nil))
				err = errors.Join(err, tree.cleanup())
				return commandTree{}, fmt.Errorf("record cache process group: %w", err)
			}
		}
	}
	return tree, nil
}

// A full inventory records every run. An eviction asks only whether a pin
// covers its path, so unrelated runs never need a process-table scan under
// the publication lock.
func scanCachePins(ctx context.Context, root, path string, measurement *cacheMeasurement) (bool, error) {
	entries, err := os.ReadDir(cachePins(root))
	if err != nil {
		return false, err
	}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		run := entry.Name()
		if !entry.Type().IsRegular() || strings.HasPrefix(run, ".") {
			continue
		}
		var pin cachePin
		if err := readJSON(filepath.Join(cachePins(root), run), &pin); err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return false, err
		}
		use, readErr := readGoBuildPin(root, run, pin)
		if readErr != nil {
			// Treat a damaged binding as covering every build partition until
			// we know whether the run is still live.
			use = goBuildPin{Partition: allGoBuildPartitions, Legacy: true}
		}
		row := cacheRunPin{Run: run, Job: pin.Job, Target: pin.Target, GoBuild: use.Partition, LegacyGoBuild: use.Legacy}
		if path != "" && !row.protects(path) {
			continue
		}
		row.Reason = cachePinReason(root, run, pin)
		live := row.Reason != "" && row.Reason != "terminal"
		if path != "" {
			if live {
				return true, nil
			}
			continue
		}
		if live {
			measurement.RunPins = append(measurement.RunPins, row)
		} else {
			measurement.expiredRuns = append(measurement.expiredRuns, run)
			measurement.ExpiredPins++
			if row.Reason == "terminal" {
				if readErr != nil {
					row.GoBuild, row.LegacyGoBuild = "", false
				}
				measurement.ReleasedPins = append(measurement.ReleasedPins, row)
			}
		}
	}
	return false, nil
}

func (pin cacheRunPin) protects(path string) bool {
	if path == legacyGoBuild {
		return pin.GoBuild == allGoBuildPartitions || pin.LegacyGoBuild
	}
	if name, ok := strings.CutPrefix(path, goBuildPartitions+"/"); ok {
		return pin.GoBuild == allGoBuildPartitions || pin.GoBuild == name
	}
	if target, ok := strings.CutPrefix(path, "cargo-target/"); ok {
		return pin.Target == target
	}
	return true // All runs pin the shared package stores.
}

func cachePinReason(root, run string, pin cachePin) string {
	if pin.PID > 0 && sameProcess(pin.Started, processStart(pin.PID)) {
		return "runner"
	}
	if reason := cacheRunProtection(run, pin.Groups); reason != "" {
		return reason
	}
	if pin.Job != "" {
		return cachePinState(root, pin.Job, run)
	}
	return ""
}

func cachePinState(root, job, run string) string {
	dir, err := jobDir(root, job)
	if err != nil {
		return ""
	}
	var s status
	if _, err = readJobStatus(dir, &s); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return ""
		}
		return "state_unavailable"
	}
	if s.RunID != run {
		return ""
	}
	if s.final {
		return "terminal"
	}
	if !s.LastEvent.IsZero() && time.Since(s.LastEvent) > idleCachePinAge {
		// An idle job left open would otherwise hold its caches forever. A
		// later resume pins a fresh partition and rebuilds what it needs.
		return "terminal"
	}
	return "resumable"
}

// idleCachePinAge is how long a resumable job without activity keeps its caches.
const idleCachePinAge = 72 * time.Hour

// startCacheMaintenance scans the caches in a psmux window of its own. The job's
// window keeps its log open, so it must close soon after the job ends, and psmux
// then ends every process started from it.
func startCacheMaintenance(ctx context.Context, jobWindow *muxWindow, root string) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	window := *jobWindow
	window.Name = "cx-cache-" + rand.Text()
	if jobWindow.Session == jobWindow.Name {
		window.Session = window.Name
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), muxLaunchTimeout)
	defer cancel()
	cmd := window.command(ctx, window.launchArgs(exe, "node", "maintain-cache", "--state", root)...)
	return errors.Join(cmd.Run(), ctx.Err())
}

func maintainReleasedCaches(ctx context.Context, root string, limit time.Duration) {
	// A payload may leave caches larger than they were at admission. Run
	// maintenance after releasing the leases, even on cancellation.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), limit)
	defer cancel()
	host, err := readHostConfig(root)
	if err == nil {
		err = maintainCaches(ctx, root, host, true)
	}
	if err != nil {
		diagnosticf("cache maintenance: %v\n", err)
	}
}

// A periodic scan starts after this many times the duration of the previous one.
const cacheScanIdleFactor time.Duration = 20

// A scan after a job waits for this many times the duration of the previous one,
// so jobs that end in quick succession share a scan.
const cacheScanReleaseFactor time.Duration = 3

type cacheScanStamp struct {
	Started     time.Time         `json:"started"`
	Finished    time.Time         `json:"finished"`
	Limit       uint64            `json:"limit"`
	Minimum     uint64            `json:"minimum"`
	PinnedBytes uint64            `json:"pinned_bytes"`
	Pressure    bool              `json:"pressure"`
	Status      string            `json:"status,omitempty"`
	Measurement *cacheMeasurement `json:"measurement"`
}

// Bytes are logical sizes at sizing time, before eviction. Cargo category
// totals include inventory outside the managed object accounting.
// A run pin protects the shared package stores and the build caches it uses.
type cacheMeasurement struct {
	AsOf                   time.Time               `json:"as_of"`
	CategoryBytes          map[string]uint64       `json:"category_bytes"`
	AllocatedCategoryBytes map[string]uint64       `json:"allocated_category_bytes,omitempty"`
	Objects                *cacheObjectMeasurement `json:"objects,omitempty"`
	CargoTarget            *cargoTargetMeasurement `json:"cargo_target,omitempty"`
	CheckedPins            bool                    `json:"checked_pins"`
	PinnedEntries          []pinnedCacheEntry      `json:"pinned_entries,omitempty"`
	RunPins                []cacheRunPin           `json:"run_pins,omitempty"`
	ReleasedPins           []cacheRunPin           `json:"released_terminal_run_pins,omitempty"`
	ExpiredPins            int                     `json:"expired_run_pins,omitempty"`
	OmittedEntries         int                     `json:"omitted_pinned_entries,omitempty"`
	OmittedRuns            int                     `json:"omitted_run_pins,omitempty"`
	OmittedReleasedPins    int                     `json:"omitted_released_terminal_run_pins,omitempty"`
	expiredRuns            []string
}

type cacheObjectMeasurement struct {
	// These are logical file bytes with hard links counted once. Reclaimable
	// bytes require every link to be in an eligible cache entry. Reclaimed
	// bytes estimate the benefit using the link count observed during sizing.
	UniqueBytes      uint64  `json:"unique_bytes"`
	ProtectedBytes   uint64  `json:"protected_bytes"`
	ReclaimableBytes uint64  `json:"reclaimable_bytes"`
	ReclaimedBytes   uint64  `json:"reclaimed_bytes"`
	AllocatedBytes   *uint64 `json:"allocated_bytes,omitempty"`
}

type pinnedCacheEntry struct {
	LastUsed time.Time `json:"last_used,omitzero"`
	Path     string    `json:"path"`
	Bytes    uint64    `json:"bytes"`
	Source   string    `json:"source"`
}

type unmanagedCargoEntry struct {
	Path           string  `json:"path"`
	Reason         string  `json:"reason"`
	Bytes          uint64  `json:"bytes"`
	AllocatedBytes *uint64 `json:"allocated_bytes,omitempty"`
	Partial        bool    `json:"partial,omitempty"`
}

type cargoTargetTotal struct {
	Bytes          uint64  `json:"bytes"`
	AllocatedBytes *uint64 `json:"allocated_bytes,omitempty"`
	Entries        int     `json:"entries"`
}

type cargoTargetMeasurement struct {
	Registered     cargoTargetTotal            `json:"registered"`
	Unmanaged      map[string]cargoTargetTotal `json:"unmanaged_by_reason,omitempty"`
	Entries        []unmanagedCargoEntry       `json:"unmanaged_entries,omitempty"`
	OmittedEntries int                         `json:"omitted_unmanaged_entries,omitempty"`
	Partial        bool                        `json:"partial,omitempty"`
}

func (t *cargoTargetTotal) add(row cacheCandidate, partial bool) *uint64 {
	var entryAllocated *uint64
	if !partial && !row.allocationUnknown {
		entryAllocated = &row.allocated
		if t.Entries == 0 {
			t.AllocatedBytes = new(uint64)
		}
		if t.AllocatedBytes != nil {
			*t.AllocatedBytes += row.allocated
		}
	} else {
		t.AllocatedBytes = nil
	}
	t.Bytes += row.bytes
	t.Entries++
	return entryAllocated
}

func (m *cacheMeasurement) addCargoTarget(row cacheCandidate, partial bool) {
	if m.CargoTarget == nil {
		m.CargoTarget = &cargoTargetMeasurement{}
	}
	report := m.CargoTarget
	report.Partial = report.Partial || partial
	if row.unmanaged == "" {
		report.Registered.add(row, partial)
		return
	}
	if report.Unmanaged == nil {
		report.Unmanaged = make(map[string]cargoTargetTotal)
	}
	total := report.Unmanaged[row.unmanaged]
	allocated := total.add(row, partial)
	report.Unmanaged[row.unmanaged] = total
	report.Entries = append(report.Entries, unmanagedCargoEntry{
		Path: row.path, Reason: row.unmanaged, Bytes: row.bytes, AllocatedBytes: allocated, Partial: partial,
	})
}

type cacheRunPin struct {
	Run           string `json:"run_id"`
	Job           string `json:"job,omitempty"`
	Target        string `json:"target,omitempty"`
	GoBuild       string `json:"go_build_partition,omitempty"`
	Reason        string `json:"reason"`
	LegacyGoBuild bool   `json:"legacy_go_build,omitempty"`
}

// The stamp is also read on the admission path. Keep the largest pinned
// entries and a bounded run sample; totals still cover every measured entry.
const cacheReportRows = 128

func (m *cacheMeasurement) finish(at time.Time) uint64 {
	m.AsOf = at
	var total uint64
	for _, entry := range m.PinnedEntries {
		total += entry.Bytes
	}
	if m.Objects != nil {
		total = m.Objects.ProtectedBytes
	}
	sort.Slice(m.PinnedEntries, func(i, j int) bool {
		a, b := m.PinnedEntries[i], m.PinnedEntries[j]
		if a.Bytes != b.Bytes {
			return a.Bytes > b.Bytes
		}
		return a.Path < b.Path
	})
	if len(m.PinnedEntries) > cacheReportRows {
		m.OmittedEntries = len(m.PinnedEntries) - cacheReportRows
		m.PinnedEntries = m.PinnedEntries[:cacheReportRows]
	}
	if len(m.RunPins) > cacheReportRows {
		m.OmittedRuns = len(m.RunPins) - cacheReportRows
		m.RunPins = m.RunPins[:cacheReportRows]
	}
	if len(m.ReleasedPins) > cacheReportRows {
		m.OmittedReleasedPins = len(m.ReleasedPins) - cacheReportRows
		m.ReleasedPins = m.ReleasedPins[:cacheReportRows]
	}
	if report := m.CargoTarget; report != nil {
		sort.Slice(report.Entries, func(i, j int) bool {
			a, b := report.Entries[i], report.Entries[j]
			if a.Bytes != b.Bytes {
				return a.Bytes > b.Bytes
			}
			return a.Path < b.Path
		})
		if len(report.Entries) > cacheReportRows {
			report.OmittedEntries = len(report.Entries) - cacheReportRows
			report.Entries = report.Entries[:cacheReportRows]
		}
	}
	return total
}

func cacheCategory(path string) string {
	if rest, ok := strings.CutPrefix(path, "packages/"); ok {
		tool, _, _ := strings.Cut(rest, "/")
		if tool == filepath.Base(goBuildPartitions) {
			return legacyGoBuild
		}
		return "packages/" + tool
	}
	return "cargo-target"
}

func maintainCaches(ctx context.Context, root string, host *hostConfig, afterRun bool) error {
	err := coordinateCacheScan(ctx, root, host.cacheMaxBytes(host.diskStatus(root).total), afterRun,
		func() diskStatus { return host.diskStatus(root) }, trimCaches)
	return errors.Join(err, reclaimCommandCheckouts(ctx, root))
}

func coordinateCacheScan(ctx context.Context, root string, limit uint64, afterRun bool, probe func() diskStatus,
	trim func(context.Context, string, uint64, func() diskStatus) (diskStatus, error)) error {
	path, err := cacheLockPath(root, cacheScanLock)
	if err != nil {
		return err
	}
	clock := timeshim.Or(contextClock(ctx))
	requested := clock.Now()
	for {
		var guard *os.File
		if afterRun {
			// A release that occurred during an older scan may have made
			// previously pinned entries reclaimable. The exiting worker can
			// wait for the next coalesced pass after publishing terminal state.
			guard, err = transferLock(ctx, path)
		} else {
			// Queued workers request maintenance without waiting for a host scan.
			guard, err = lockPath(path, os.O_CREATE)
		}
		if err != nil || guard == nil {
			return err
		}
		delay, err := scanCaches(ctx, root, cacheScanPath(root),
			limit, afterRun, requested, probe, trim)
		closeBestEffort(guard)
		if err != nil || delay == 0 {
			return err
		}
		if err := timeshim.Sleep(ctx, clock, delay); err != nil {
			return err
		}
	}
}

func scanCaches(ctx context.Context, root, stampPath string, limit uint64, afterRun bool, requested time.Time,
	probe func() diskStatus, trim func(context.Context, string, uint64, func() diskStatus) (diskStatus, error)) (time.Duration, error) {
	disk := probe()
	pressure := disk.belowMinimum()
	clock := timeshim.Or(contextClock(ctx))
	var stamp cacheScanStamp
	if err := readJSON(stampPath, &stamp); err != nil && !os.IsNotExist(err) {
		return 0, err
	}
	interval := max(time.Second, cacheScanReleaseFactor*stamp.Finished.Sub(stamp.Started))
	if pressure || !afterRun {
		// A scan of a large cache slows every file operation on its disk, so
		// periodic scans take a bounded share of the time. Low disk space keeps
		// them more frequent because queued jobs wait for the reclaimed bytes.
		share := cacheScanIdleFactor
		if pressure {
			share = 1
		}
		interval = max(diskRecoveryInterval, share*stamp.Finished.Sub(stamp.Started))
	}
	elapsed := clock.Now().Sub(stamp.Finished)
	if stamp.Limit == limit && stamp.Minimum == disk.minimum && stamp.Pressure == pressure {
		if afterRun && !stamp.Started.Before(requested) {
			return 0, nil
		}
		if elapsed >= 0 && elapsed < interval {
			if afterRun {
				return interval - elapsed, nil
			}
			return 0, nil
		}
	}
	started := clock.Now()
	result, err := trim(ctx, root, limit, probe)
	// A canceled scan hands off to another worker. A completed attempt
	// throttles the next scan. Keep the previous measurement if this scan
	// failed or missed part of a cache tree.
	if ctx.Err() == nil {
		var expired []string
		stamp.Started, stamp.Finished = started, clock.Now()
		stamp.Limit, stamp.Minimum, stamp.Pressure = limit, disk.minimum, pressure
		switch {
		case err != nil:
			stamp.Status = "failed"
		case result.cacheScanIncomplete || result.cacheMeasurement == nil:
			// A skipped cache root returns only disk facts. It cannot replace
			// a measurement, even if maintenance had no error to report.
			stamp.Status = "partial"
		default:
			stamp.Status = "complete"
			stamp.Measurement = result.cacheMeasurement
			stamp.PinnedBytes = stamp.Measurement.finish(stamp.Finished)
			expired = stamp.Measurement.expiredRuns
		}
		if stampErr := writeJSON(stampPath, stamp); stampErr != nil {
			err = errors.Join(err, stampErr)
		} else {
			// Keep pin cleanup evidence until the complete report is durable.
			for _, run := range expired {
				if cleanupErr := removeExpiredCachePin(ctx, root, run); cleanupErr != nil {
					return 0, cleanupErr
				}
			}
		}
	}
	return 0, err
}

func removeExpiredCachePin(ctx context.Context, root, run string) error {
	guard, err := lockCachePublication(ctx, root)
	if err != nil {
		return err
	}
	defer closeBestEffort(guard)
	path := filepath.Join(cachePins(root), run)
	var pin cachePin
	if err = readJSON(path, &pin); os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return err
	}
	// A runner can republish this run between measurement and stamp write.
	if reason := cachePinReason(root, run, pin); reason == "" || reason == "terminal" {
		removeBestEffort(path)
		removeBestEffort(goBuildPinPath(root, run))
	}
	return nil
}

type cacheCandidate struct {
	lastUsed          time.Time
	path              string
	lease             string
	identity          string
	registration      cacheIdentity
	unmanaged         string
	bytes             uint64
	unsharedBytes     uint64
	allocated         uint64
	unsharedAllocated uint64
	shared            map[cacheFileID]cacheFileLinks
	allocationUnknown bool
}

type cacheFileID struct {
	volume uint64
	index  uint64
}

type cacheFileInfo struct {
	id               cacheFileID
	links, allocated uint64
	allocationKnown  bool
}

type cacheFileLinks struct {
	bytes     uint64
	allocated uint64
	links     uint64 // Link count on the filesystem.
	seen      uint64 // Links counted within the scanned cache trees.
}

func loadCacheCandidate(cache *os.Root, root, path, lease string, inventory bool) (cacheCandidate, error) {
	var registered cacheIdentity
	regErr := readJSON(cacheRecord(root, path), &registered)
	if !inventory && regErr != nil {
		if errors.Is(regErr, fs.ErrNotExist) {
			return cacheCandidate{}, nil
		}
		return cacheCandidate{}, regErr
	}
	var lastUsed time.Time
	for parent := path; parent != "."; parent = filepath.Dir(parent) {
		info, err := cache.Lstat(parent)
		if errors.Is(err, fs.ErrNotExist) || (err == nil && !cacheDirectory(info)) {
			return cacheCandidate{}, nil
		}
		if err != nil {
			return cacheCandidate{}, err
		}
		if parent == path {
			lastUsed = info.ModTime()
		}
	}
	row := cacheCandidate{path: filepath.ToSlash(path), lease: lease, registration: registered, lastUsed: lastUsed}
	switch {
	case errors.Is(regErr, fs.ErrNotExist):
		row.unmanaged = "unregistered"
		if name := filepath.Base(path); name == "debug" || name == "release" {
			row.unmanaged = "legacy_layout"
		}
	case regErr != nil || registered.Directory == "" || registered.Nonce == "":
		row.unmanaged = "invalid_registration"
	default:
		key, err := jobDirectoryKey(filepath.Join(cache.Name(), path))
		if inventory && errors.Is(err, fs.ErrNotExist) {
			return cacheCandidate{}, nil
		}
		if err != nil {
			return cacheCandidate{}, err
		}
		if !inventory && !sameDirectoryKey(registered.Directory, key) {
			return cacheCandidate{}, nil
		}
		row.identity = key
		markerPath := filepath.Join(path, cacheIdentityFile)
		info, err := cache.Lstat(markerPath)
		switch {
		case errors.Is(err, fs.ErrNotExist) || err == nil && !info.Mode().IsRegular():
			row.unmanaged = "nonce_mismatch"
		case err != nil:
			return cacheCandidate{}, err
		default:
			marker, readErr := cache.ReadFile(markerPath)
			if readErr != nil && !errors.Is(readErr, fs.ErrNotExist) {
				return cacheCandidate{}, readErr
			}
			if string(marker) != registered.Nonce {
				row.unmanaged = "nonce_mismatch"
			} else if !sameDirectoryKey(registered.Directory, key) {
				row.unmanaged = "identity_mismatch"
			}
		}
	}
	if row.unmanaged != "" && !inventory {
		return cacheCandidate{}, nil
	}
	return row, nil
}

func cacheCandidates(cache *os.Root, root string) ([]cacheCandidate, error) {
	var candidates []cacheCandidate
	add := func(path, lease string, inventory bool) error {
		row, err := loadCacheCandidate(cache, root, path, lease, inventory)
		if row.path != "" {
			candidates = append(candidates, row)
		}
		return err
	}
	entries, err := fs.ReadDir(cache.FS(), "cargo-target")
	if err != nil {
		return nil, err
	}
	for _, project := range entries {
		if !project.IsDir() {
			continue
		}
		if _, pathErr := jobPath("", strings.TrimPrefix(project.Name(), ".job-")); pathErr != nil {
			continue
		}
		info, infoErr := project.Info()
		if infoErr != nil {
			return nil, infoErr
		}
		if !cacheDirectory(info) {
			continue
		}
		repos, readErr := fs.ReadDir(cache.FS(), "cargo-target/"+project.Name())
		if readErr != nil {
			return nil, readErr
		}
		for _, repo := range repos {
			if !repo.IsDir() {
				continue
			}
			key := project.Name() + "/" + repo.Name()
			if err = add(filepath.Join("cargo-target", key), cargoTargetLease(root, key), true); err != nil {
				return nil, err
			}
		}
	}
	lease := filepath.Join(packageCachePath(root), ".lease")
	if err = add(legacyGoBuild, lease, false); err != nil {
		return nil, err
	}
	if info, statErr := cache.Lstat(goBuildPartitions); statErr == nil && cacheDirectory(info) {
		partitions, readErr := fs.ReadDir(cache.FS(), goBuildPartitions)
		if readErr != nil {
			return nil, readErr
		}
		for _, partition := range partitions {
			path, pathErr := jobPath(goBuildPartitions, partition.Name())
			if !partition.IsDir() || pathErr != nil {
				continue
			}
			if err = add(path, goBuildLease(root, partition.Name()), false); err != nil {
				return nil, err
			}
		}
	} else if statErr != nil && !errors.Is(statErr, fs.ErrNotExist) {
		return nil, statErr
	}
	for _, pkg := range packageCaches {
		if pkg.dir != "cargo" {
			if err = add(filepath.Join("packages", pkg.dir), lease, false); err != nil {
				return nil, err
			}
		}
	}
	// Leave credentials, binaries, configuration and locks in CARGO_HOME.
	for _, group := range cargoDownloads {
		for _, name := range group.children {
			if err = add(filepath.Join("packages", "cargo", group.dir, name), lease, false); err != nil {
				return nil, err
			}
		}
	}
	return candidates, nil
}

func trimCaches(ctx context.Context, root string, limit uint64, probe func() diskStatus) (diskStatus, error) {
	return trimCacheTrees(ctx, root, limit, probe, cacheMountID)
}

func openCacheTree(root string, mountID func(*os.File) (uint64, error)) (*os.Root, uint64, error) {
	state, err := os.OpenRoot(root)
	if err != nil {
		return nil, 0, err
	}
	defer closeBestEffort(state)
	info, err := state.Lstat("cache")
	if err != nil {
		return nil, 0, err
	}
	if !cacheDirectory(info) {
		return nil, 0, nil
	}
	mount, err := rootedMount(state, ".", mountID)
	if err != nil {
		return nil, 0, err
	}
	cache, err := state.OpenRoot("cache")
	if err != nil {
		return nil, 0, err
	}
	if id, mountErr := rootedMount(cache, ".", mountID); mountErr != nil || mount != id {
		closeBestEffort(cache)
		return nil, 0, mountErr
	}
	return cache, mount, nil
}

func trimCacheTrees(ctx context.Context, root string, limit uint64, probe func() diskStatus, mountID func(*os.File) (uint64, error)) (diskStatus, error) {
	cache, mount, err := openCacheTree(root, mountID)
	if err != nil {
		return diskStatus{}, err
	}
	if cache == nil {
		return probe(), nil
	}
	defer closeBestEffort(cache)
	if err = removeDetachedCaches(ctx, cache, mount, mountID); err != nil {
		return diskStatus{}, err
	}
	candidates, err := cacheCandidates(cache, root)
	if err != nil {
		return diskStatus{}, err
	}
	if candidates, err = relieveDiskPressure(ctx, root, cache, candidates, probe, mount, mountID); err != nil {
		return diskStatus{}, err
	}
	var incomplete bool
	measurement := &cacheMeasurement{CategoryBytes: make(map[string]uint64), AllocatedCategoryBytes: make(map[string]uint64)}
	var total, allocated uint64
	var allocationUnknown, cargoAllocationUnknown bool
	shared := make(map[cacheFileID]cacheFileLinks)
	for i := range candidates {
		row := &candidates[i]
		partial, sizeErr := sizeCacheTree(ctx, cache, row, mount, mountID)
		if row.unmanaged != "" {
			if err = ctx.Err(); err != nil {
				return diskStatus{}, err
			}
			partial = partial || sizeErr != nil
			measurement.addCargoTarget(*row, partial)
			measurement.CategoryBytes["cargo-target"] += row.bytes
			measurement.AllocatedCategoryBytes["cargo-target"] += row.allocated
			cargoAllocationUnknown = cargoAllocationUnknown || partial || row.allocationUnknown
			row.lease = ""
			continue
		}
		incomplete = incomplete || partial
		if sizeErr != nil {
			if errors.Is(sizeErr, errUnsafeCacheTree) || errors.Is(sizeErr, fs.ErrNotExist) {
				row.lease = ""
				continue
			}
			return diskStatus{}, sizeErr
		}
		total += row.unsharedBytes
		allocated += row.unsharedAllocated
		allocationUnknown = allocationUnknown || row.allocationUnknown
		category := cacheCategory(row.path)
		if category == "cargo-target" {
			measurement.addCargoTarget(*row, partial)
		}
		measurement.CategoryBytes[category] += row.bytes
		measurement.AllocatedCategoryBytes[category] += row.allocated
		for id, object := range row.shared {
			all := shared[id]
			if all.seen > 0 && (all.bytes != object.bytes || all.links != object.links) {
				incomplete = true
			}
			all.bytes, all.links = max(all.bytes, object.bytes), max(all.links, object.links)
			all.allocated = max(all.allocated, object.allocated)
			all.seen += object.seen
			shared[id] = all
		}
	}
	for _, object := range shared {
		if object.seen > object.links {
			incomplete = true
		}
		total += object.bytes
		allocated += object.allocated
	}
	sort.SliceStable(candidates, func(i, j int) bool {
		return candidates[i].lastUsed.Before(candidates[j].lastUsed)
	})
	objects := cacheObjectMeasurement{UniqueBytes: total}
	if allocationUnknown {
		measurement.AllocatedCategoryBytes = nil
	} else {
		objects.AllocatedBytes = &allocated
		if cargoAllocationUnknown {
			delete(measurement.AllocatedCategoryBytes, "cargo-target")
		}
	}
	measurement.Objects = &objects
	disk := probe()
	_, err = scanCachePins(ctx, root, "", measurement)
	if err != nil {
		return disk, err
	}
	if total <= limit && !disk.belowMinimum() {
		disk.cacheMeasurement = measurement
		disk.cacheScanIncomplete = incomplete
		return disk, nil
	}
	measurement.CheckedPins = true
	protected := make(map[cacheFileID]bool)
	eligible := make(map[cacheFileID]uint64)
	for i := range candidates {
		if err = ctx.Err(); err != nil {
			return disk, err
		}
		row := &candidates[i]
		if row.lease == "" || row.bytes == 0 && !disk.belowMinimum() {
			continue
		}
		var source string
		source, err = measuredCacheProtection(ctx, root, *row, measurement.RunPins)
		if err != nil {
			return disk, err
		}
		if source == "missing_lease" {
			row.lease = ""
			continue
		}
		if source != "" {
			measurement.PinnedEntries = append(measurement.PinnedEntries, pinnedCacheEntry{
				Path: row.path, Bytes: row.bytes, Source: source, LastUsed: row.lastUsed,
			})
			objects.ProtectedBytes += row.unsharedBytes
			for id := range row.shared {
				protected[id] = true
			}
			row.lease = ""
			continue
		}
		objects.ReclaimableBytes += row.unsharedBytes
		for id, object := range row.shared {
			eligible[id] += object.seen
		}
	}
	for id, object := range shared {
		if protected[id] {
			objects.ProtectedBytes += object.bytes
		}
		if eligible[id] == object.seen && object.seen == object.links {
			objects.ReclaimableBytes += object.bytes
		}
	}
	for _, row := range candidates {
		if total <= limit && !disk.belowMinimum() {
			break
		}
		if err = ctx.Err(); err != nil {
			return disk, err
		}
		if row.lease == "" || (row.bytes == 0 && !disk.belowMinimum()) {
			continue
		}
		var removed bool
		disk, removed, err = evictCacheCandidate(ctx, root, cache, row, total > limit, probe, mount, mountID)
		if err != nil {
			return disk, err
		}
		if !removed {
			incomplete = incomplete || disk.cacheScanIncomplete
			continue
		}
		total -= row.unsharedBytes
		objects.ReclaimedBytes += row.unsharedBytes
		for id, object := range row.shared {
			all := shared[id]
			all.seen -= object.seen
			all.links -= min(all.links, object.seen)
			if all.seen == 0 {
				total -= all.bytes
				if all.links == 0 {
					objects.ReclaimedBytes += all.bytes
				}
			}
			shared[id] = all
		}
		if disk.belowMinimum() {
			disk = probe()
		}
	}
	// An open job keeps its whole partition, but not the entries every build left behind.
	for i := range candidates {
		if total <= limit && !disk.belowMinimum() {
			break
		}
		row := &candidates[i]
		pinned := slices.IndexFunc(measurement.PinnedEntries, func(entry pinnedCacheEntry) bool { return entry.Path == row.path })
		if pinned < 0 || row.path != legacyGoBuild && !strings.HasPrefix(row.path, goBuildPartitions+"/") {
			continue
		}
		var trimmed uint64
		trimmed, err = trimGoBuildEntries(ctx, cache, row.path, time.Now().Add(-goBuildEntryAge), mount, mountID)
		// A build can add entries after the measurement, so the sizes only approximate each other.
		trimmed = min(trimmed, row.unsharedBytes, objects.ProtectedBytes)
		total -= trimmed
		row.bytes -= trimmed
		row.unsharedBytes -= trimmed
		measurement.PinnedEntries[pinned].Bytes -= trimmed
		objects.ProtectedBytes -= trimmed
		objects.ReclaimableBytes += trimmed
		objects.ReclaimedBytes += trimmed
		if err != nil {
			return disk, err
		}
		if disk.belowMinimum() {
			disk = probe()
		}
	}
	if total > limit || disk.belowMinimum() {
		if rotateErr := rotateGoBuildCache(ctx, root, candidates, limit, disk.belowMinimum()); rotateErr != nil {
			return disk, rotateErr
		}
	}
	disk.cacheMeasurement = measurement
	disk.cacheScanIncomplete = incomplete
	return disk, nil
}

// relieveDiskPressure evicts the least recently used unprotected entries until
// the disk is above its minimum, and returns the remaining candidates. Queued
// jobs wait for these bytes, and sizing a large cache first can take many
// minutes. The measurement that follows covers only what is left.
func relieveDiskPressure(ctx context.Context, root string, cache *os.Root, candidates []cacheCandidate,
	probe func() diskStatus, mount uint64, mountID func(*os.File) (uint64, error)) ([]cacheCandidate, error) {
	disk := probe()
	if !disk.belowMinimum() {
		return candidates, nil
	}
	sort.SliceStable(candidates, func(i, j int) bool {
		return candidates[i].lastUsed.Before(candidates[j].lastUsed)
	})
	pins := &cacheMeasurement{}
	if _, err := scanCachePins(ctx, root, "", pins); err != nil {
		return nil, err
	}
	kept := make([]cacheCandidate, 0, len(candidates))
	for i, row := range candidates {
		if !disk.belowMinimum() {
			return append(kept, candidates[i:]...), nil
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var removed bool
		if row.unmanaged == "" && row.lease != "" {
			source, err := measuredCacheProtection(ctx, root, row, pins.RunPins)
			if err != nil {
				return nil, err
			}
			if source == "" {
				if _, removed, err = evictCacheCandidate(ctx, root, cache, row, false, probe, mount, mountID); err != nil {
					return nil, err
				}
			}
		}
		if removed {
			disk = probe()
		} else {
			kept = append(kept, row)
		}
	}
	return kept, nil
}

// evictCacheCandidate holds the publication lock only to move the entry aside.
// Deleting a large tree can take many minutes, and starting jobs need that lock.
func evictCacheCandidate(ctx context.Context, root string, cache *os.Root, row cacheCandidate, overBudget bool,
	probe func() diskStatus, mount uint64, mountID func(*os.File) (uint64, error)) (diskStatus, bool, error) {
	disk, moved, err := detachCacheCandidate(ctx, root, cache, row, overBudget, probe, mount, mountID)
	if err != nil || moved == "" {
		return disk, false, err
	}
	err = removeCacheTree(ctx, cache, moved, row.identity, mount, mountID, true)
	if errors.Is(err, errUnsafeCacheTree) {
		disk.cacheScanIncomplete = true
		return disk, false, nil
	}
	return disk, err == nil, err
}

// detachCacheCandidate moves an unused entry to cacheRemovalDir and returns its new
// path, or an empty path if the entry must stay.
func detachCacheCandidate(ctx context.Context, root string, cache *os.Root, row cacheCandidate, overBudget bool,
	probe func() diskStatus, mount uint64, mountID func(*os.File) (uint64, error)) (diskStatus, string, error) {
	guard, err := lockCachePublication(ctx, root)
	if err != nil {
		return diskStatus{}, "", err
	}
	defer closeBestEffort(guard)
	// Only this scanner subtracts from the measured logical total. Free
	// space can recover independently while we wait to evict this entry.
	disk := probe()
	if (!overBudget || row.bytes == 0) && !disk.belowMinimum() {
		return disk, "", nil
	}
	lease, _, err := lockUnpinnedCache(ctx, root, row)
	if err != nil {
		return disk, "", err
	}
	if lease == nil {
		disk.cacheScanIncomplete = true
		return disk, "", nil
	}
	defer closeBestEffort(lease)
	rel := filepath.FromSlash(row.path)
	current, err := loadCacheCandidate(cache, root, rel, row.lease, false)
	if err != nil {
		return disk, "", err
	}
	if current.path == "" || current.identity != row.identity || current.registration != row.registration {
		disk.cacheScanIncomplete = true
		return disk, "", nil
	}
	if id, mountErr := rootedMount(cache, rel, mountID); mountErr != nil || id != mount {
		disk.cacheScanIncomplete = true
		return disk, "", mountErr
	}
	if err = ensureCacheDir(filepath.Join(root, "cache", cacheRemovalDir)); err != nil {
		return disk, "", err
	}
	moved := filepath.Join(cacheRemovalDir, rand.Text())
	if err = cache.Rename(rel, moved); err != nil {
		// Windows refuses to move a directory while a file in it is open.
		disk.cacheScanIncomplete = true
		return disk, "", nil
	}
	return disk, moved, nil
}

// cacheRemovalDir holds evicted entries until they are deleted.
const cacheRemovalDir = ".removing"

// removeDetachedCaches finishes deletions that an earlier scan did not complete.
func removeDetachedCaches(ctx context.Context, cache *os.Root, mount uint64, mountID func(*os.File) (uint64, error)) error {
	entries, err := fs.ReadDir(cache.FS(), cacheRemovalDir)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	for _, entry := range entries {
		err = removeCacheTree(ctx, cache, filepath.Join(cacheRemovalDir, entry.Name()), "", mount, mountID, true)
		if err != nil {
			if ctx.Err() != nil {
				return err
			}
			diagnosticf("cache maintenance: %v\n", err)
		}
	}
	return nil
}

// goBuildEntryAge is how long an unused entry stays in a build cache that is over
// budget while jobs still use it. Go refreshes an entry's modification time on use,
// at most once an hour, and treats a missing entry as work to redo. The age must
// exceed the longest build, which can read an entry it looked up at its start.
const goBuildEntryAge = 6 * time.Hour

// trimGoBuildEntries deletes entries of a live Go build cache that were last used
// before cutoff, the way go itself trims its cache, and returns the bytes deleted.
func trimGoBuildEntries(ctx context.Context, cache *os.Root, path string, cutoff time.Time, mount uint64, mountID func(*os.File) (uint64, error)) (uint64, error) {
	var trimmed uint64
	for i := range 256 {
		if err := ctx.Err(); err != nil {
			return trimmed, err
		}
		shard := path + "/" + fmt.Sprintf("%02x", i)
		if id, err := rootedMount(cache, filepath.FromSlash(shard), mountID); err != nil || id != mount {
			continue // Not a directory of this cache, or not created yet.
		}
		entries, err := fs.ReadDir(cache.FS(), shard)
		if err != nil {
			continue
		}
		for _, entry := range entries {
			name := entry.Name()
			if !entry.Type().IsRegular() || !strings.HasSuffix(name, "-a") && !strings.HasSuffix(name, "-d") {
				continue
			}
			info, err := entry.Info()
			if err != nil || !info.ModTime().Before(cutoff) {
				continue
			}
			// Windows keeps a file that a build has open. The next scan tries again.
			if cache.Remove(filepath.FromSlash(shard+"/"+name)) == nil {
				trimmed += uint64(info.Size())
			}
		}
	}
	return trimmed, nil
}

func rotateGoBuildCache(ctx context.Context, root string, candidates []cacheCandidate, limit uint64, diskPressure bool) error {
	guard, err := lockCachePublication(ctx, root)
	if err != nil {
		return err
	}
	defer closeBestEffort(guard)
	current, err := goBuildPartition(root)
	if err != nil || current == "" {
		return err
	}
	path := goBuildPartitions + "/" + current
	for _, row := range candidates {
		if row.path == path && row.bytes > 0 && (diskPressure || row.bytes >= limit/2) {
			// Future jobs share a fresh partition. A live or resumable job
			// keeps the partition already bound to its run.
			_, err = newGoBuildPartition(root)
			return err
		}
	}
	return nil
}

func measuredCacheProtection(ctx context.Context, root string, row cacheCandidate, pins []cacheRunPin) (string, error) {
	if slices.ContainsFunc(pins, func(pin cacheRunPin) bool { return pin.protects(row.path) }) {
		return "run_pin", nil
	}
	// An exclusive lease probe must not race a runner acquiring its
	// shared lease during publication.
	guard, err := lockCachePublication(ctx, root)
	if err != nil {
		return "", err
	}
	defer closeBestEffort(guard)
	lease, reason, err := tryCacheLease(row.lease)
	if lease != nil {
		closeBestEffort(lease)
	}
	return reason, err
}

func lockUnpinnedCache(ctx context.Context, root string, row cacheCandidate) (*os.File, string, error) {
	pinned, err := scanCachePins(ctx, root, row.path, &cacheMeasurement{})
	if err != nil {
		return nil, "", err
	}
	if pinned {
		return nil, "run_pin", nil
	}
	return tryCacheLease(row.lease)
}

func tryCacheLease(path string) (*os.File, string, error) {
	lease, err := lockPath(path, 0)
	if os.IsNotExist(err) {
		return nil, "missing_lease", nil
	}
	if err != nil {
		return nil, "", err
	}
	if lease == nil {
		return nil, "held_lease", nil
	}
	return lease, "", nil
}

var errUnsafeCacheTree = errors.New("cache tree identity or mount changed")

func rootedMount(root *os.Root, name string, mountID func(*os.File) (uint64, error)) (uint64, error) {
	f, err := root.Open(name)
	if err != nil {
		return 0, err
	}
	defer closeBestEffort(f)
	return mountID(f)
}

func sizeCacheTree(ctx context.Context, cache *os.Root, row *cacheCandidate, mount uint64, mountID func(*os.File) (uint64, error)) (bool, error) {
	for dir := filepath.Dir(filepath.FromSlash(row.path)); dir != "."; dir = filepath.Dir(dir) {
		id, err := rootedMount(cache, dir, mountID)
		if errors.Is(err, fs.ErrNotExist) {
			return true, err
		}
		if err != nil {
			return false, err
		}
		if id != mount {
			return false, errUnsafeCacheTree
		}
	}
	var incomplete bool
	// A build can remove a child between directory enumeration and opening it.
	skipMissing := func(d fs.DirEntry) error {
		incomplete = true
		if d != nil && d.IsDir() {
			return fs.SkipDir
		}
		return nil
	}
	err := fs.WalkDir(cache.FS(), row.path, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return skipMissing(d)
			}
			return err
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if path == row.path+"/"+cacheIdentityFile || (!d.IsDir() && !d.Type().IsRegular()) {
			return nil
		}
		info, err := d.Info()
		if errors.Is(err, fs.ErrNotExist) {
			return skipMissing(d)
		}
		if err != nil {
			return err
		}
		if d.IsDir() {
			if !cacheDirectory(info) {
				return errUnsafeCacheTree
			}
			id, err := rootedMount(cache, filepath.FromSlash(path), mountID)
			if errors.Is(err, fs.ErrNotExist) {
				return skipMissing(d)
			}
			if err != nil {
				return err
			}
			if id != mount {
				return errUnsafeCacheTree
			}
		}
		if info.Mode().IsRegular() {
			size := uint64(info.Size())
			file, err := cacheFileMetadata(cache, path, info)
			if errors.Is(err, fs.ErrNotExist) {
				return skipMissing(d)
			}
			if err != nil {
				// A file may deny a metadata handle while a build uses it.
				// Leave this tree alone and continue measuring other entries.
				incomplete = true
				row.lease = ""
				return nil
			}
			row.allocationUnknown = row.allocationUnknown || !file.allocationKnown
			if row.unmanaged != "" {
				row.bytes += size
				row.allocated += file.allocated
				return nil
			}
			if file.links > 1 {
				if row.shared == nil {
					row.shared = make(map[cacheFileID]cacheFileLinks)
				}
				object := row.shared[file.id]
				if object.seen > 0 && (object.bytes != size || object.links != file.links) {
					incomplete = true
				}
				if object.seen == 0 {
					object.bytes, object.links, object.allocated = size, file.links, file.allocated
				}
				object.seen++
				row.shared[file.id] = object
				size = object.bytes
			} else {
				row.unsharedBytes += size
				row.unsharedAllocated += file.allocated
			}
			row.bytes += size
			row.allocated += file.allocated
			if accessed := cacheAccessTime(info); accessed.After(row.lastUsed) {
				row.lastUsed = accessed
			}
		}
		if stamp := info.ModTime(); stamp.After(row.lastUsed) {
			row.lastUsed = stamp
		}
		return nil
	})
	return incomplete, err
}

// Open each directory before enumerating it. A mount introduced after sizing
// cannot redirect recursive deletion into another filesystem or a bind source.
func removeCacheTree(ctx context.Context, parent *os.Root, name, expected string, mount uint64, mountID func(*os.File) (uint64, error), writable bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	info, err := parent.Lstat(name)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.IsDir() {
		if !cacheDirectory(info) {
			return errUnsafeCacheTree
		}
		dir, err := parent.OpenRoot(name)
		if err != nil {
			return err
		}
		err = emptyCacheTree(ctx, dir, expected, mount, mountID, writable)
		closeBestEffort(dir)
		if err != nil {
			return err
		}
	} else if expected != "" {
		return errUnsafeCacheTree
	} else if writable && runtime.GOOS == "windows" && info.Mode().IsRegular() && info.Mode().Perm()&0200 == 0 {
		if err := parent.Chmod(name, info.Mode().Perm()|0200); err != nil {
			return err
		}
	}
	if err := parent.Remove(name); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

func emptyCacheTree(ctx context.Context, dir *os.Root, expected string, mount uint64, mountID func(*os.File) (uint64, error), writable bool) error {
	f, err := dir.Open(".")
	if err != nil {
		return err
	}
	defer closeBestEffort(f)
	id, err := mountID(f)
	if err != nil {
		return err
	}
	if id != mount {
		return errUnsafeCacheTree
	}
	if expected != "" {
		key, keyErr := jobDirectoryFileKey(f)
		if keyErr != nil {
			return keyErr
		}
		if key != expected {
			return errUnsafeCacheTree
		}
	}
	if writable {
		info, statErr := f.Stat()
		if statErr != nil {
			return statErr
		}
		if info.Mode().Perm()&0200 == 0 {
			if err = dir.Chmod(".", info.Mode().Perm()|0200); err != nil {
				return err
			}
		}
	}
	entries, err := f.ReadDir(-1)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if expected != "" && entry.Name() == cacheIdentityFile {
			continue
		}
		if err := removeCacheTree(ctx, dir, entry.Name(), "", mount, mountID, writable); err != nil {
			return err
		}
	}
	if expected != "" {
		return removeCacheTree(ctx, dir, cacheIdentityFile, "", mount, mountID, writable)
	}
	return nil
}

// cleanHostGoCache is replaced in tests, which must not empty a real build cache.
var cleanHostGoCache = cleanUserGoCache

// userGoCacheCleaned rate-limits cleanUserGoCache across the jobs of one node process.
var userGoCacheCleaned struct {
	sync.Mutex
	at time.Time
}

// cleanUserGoCache empties the host user's own Go build cache when cx's
// managed caches could not bring the disk above min_free_bytes. Builds outside
// cx (development, release gates) fill that cache without bound; it only
// costs a rebuild. It returns the cleaned directory, or "" when nothing ran.
func cleanUserGoCache(ctx context.Context, root string) (string, error) {
	userGoCacheCleaned.Lock()
	defer userGoCacheCleaned.Unlock()
	if !userGoCacheCleaned.at.IsZero() && time.Since(userGoCacheCleaned.at) < 10*time.Minute {
		return "", nil
	}
	gobin, err := exec.LookPath("go")
	if err != nil {
		return "", nil
	}
	out, err := exec.CommandContext(ctx, gobin, "env", "GOCACHE").Output()
	cache := strings.TrimSpace(string(out))
	if err != nil || cache == "" || cache == "off" {
		return "", err
	}
	// cx's own partitions are rotated by cache maintenance, never cleaned here:
	// other jobs build in them. The identity file marks one under any state
	// root, which matters when this node itself runs inside a cx job.
	if rel, relErr := filepath.Rel(root, cache); relErr == nil && filepath.IsLocal(rel) {
		return "", nil
	}
	if _, statErr := os.Lstat(filepath.Join(cache, cacheIdentityFile)); !os.IsNotExist(statErr) {
		return "", statErr
	}
	userGoCacheCleaned.at = time.Now()
	if out, err = exec.CommandContext(ctx, gobin, "clean", "-cache").CombinedOutput(); err != nil {
		return "", fmt.Errorf("%w: %s", err, strings.TrimSpace(string(out)))
	}
	return cache, nil
}
