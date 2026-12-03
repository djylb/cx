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

func (d diskStatus) queueReason() string {
	switch {
	case d.err != nil:
		return "disk free space unavailable"
	case d.belowMinimum():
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

const goModuleCacheDir = "go-mod"

var packageCaches = []struct {
	dir  string
	keys []string
}{
	{dir: "npm", keys: []string{"npm_config_cache"}},
	{dir: "pnpm", keys: []string{"PNPM_STORE_DIR", "npm_config_store_dir"}},
	{dir: "yarn", keys: []string{"YARN_CACHE_FOLDER"}},
	{dir: "pip", keys: []string{"PIP_CACHE_DIR"}},
	{dir: "cargo", keys: []string{"CARGO_HOME"}},
	{dir: "go-build", keys: []string{"GOCACHE"}},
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

func lockCaches(ctx context.Context, root string) (*os.File, error) {
	path, err := cacheLockPath(root)
	if err != nil {
		return nil, err
	}
	return transferLock(ctx, path)
}

func cacheLockPath(root string) (string, error) {
	targets := cargoCachePath(root)
	for _, path := range []string{filepath.Dir(targets), targets, filepath.Join(targets, ".leases"), packageCachePath(root), cacheRecords(root), cachePins(root)} {
		if err := ensureCacheDir(path); err != nil {
			return "", err
		}
	}
	return filepath.Join(targets, ".leases", ".maintenance"), nil
}

const jobTempDir = "tmp"

func (r *runner) prepareJobTemp() error {
	tmp := filepath.Join(r.dir, jobTempDir)
	if err := ensureCacheDir(tmp); err != nil {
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
	job, err := os.OpenRoot(path)
	if err != nil {
		return err
	}
	defer closeBestEffort(job)
	mount, err := rootedMount(job, ".", cacheMountID)
	if err != nil {
		return err
	}
	return removeCacheTree(ctx, job, jobTempDir, "", mount, cacheMountID, true)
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
	guard, err := lockCaches(r.ctx, r.root)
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
			for _, lease := range use.leases {
				closeBestEffort(lease)
			}
		}
	}()
	if key != "" {
		r.targetLease, err = shareCache(cargoTargetLease(r.root, key))
		if err != nil {
			return err
		}
		use.leases = append(use.leases, r.targetLease)
	}
	r.packageLease, err = shareCache(filepath.Join(packages, ".lease"))
	if err != nil {
		return err
	}
	use.leases = append(use.leases, r.packageLease)
	if r.c.RunID != "" {
		use.path, err = jobPath(cachePins(r.root), r.c.RunID)
		if err != nil {
			return err
		}
		// A resume may share its run ID with surviving children. Keep the
		// still-live process groups recorded by its previous runner.
		if readErr := readJSON(use.path, &use.pin); readErr != nil && !os.IsNotExist(readErr) {
			return readErr
		}
	}
	use.pin.Job = waitJobID(r.s.Project, r.s.Job)
	use.pin.Target, use.pin.PID, use.pin.Started = key, r.s.PID, r.s.RunnerStart
	if use.path != "" {
		// Register before launching a child. Unlike a runner handle, this
		// record survives a runner crash and an ordinary foreground exit.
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
		if use.path != "" {
			state := cachePinState(r.root, use.pin.Job, r.c.RunID)
			if (state == "" || state == "terminal") && cacheRunProtection(r.c.RunID, use.pin.Groups) == "" {
				removeBestEffort(use.path)
			}
		}
	}
	closeBestEffort(r.targetLease)
	closeBestEffort(r.packageLease)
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

func prepareCacheEntry(root, rel string) error {
	path := filepath.Join(root, "cache", rel)
	if err := os.Mkdir(path, 0700); err != nil {
		if os.IsExist(err) {
			// Pre-existing directories are available to tools but are never
			// adopted for eviction. A replacement cannot inherit registration.
			return ensureCacheDir(path)
		}
		return err
	}
	key, err := jobDirectoryKey(path)
	if err != nil {
		return err
	}
	nonce := rand.Text()
	if err := writeJobBytes(filepath.Join(path, cacheIdentityFile), []byte(nonce)); err != nil {
		return err
	}
	return writeJSON(cacheRecord(root, rel), cacheIdentity{Directory: key, Nonce: nonce})
}

type cachePin struct {
	Job     string `json:"job,omitempty"`
	Target  string `json:"target"`
	Groups  []int  `json:"groups,omitempty"`
	PID     int    `json:"pid"`
	Started uint64 `json:"started"`
}

type cacheUse struct {
	path   string
	leases []*os.File
	pin    cachePin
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

// Run pins protect surviving payloads and registered runs that can still resume.
func scanCachePins(ctx context.Context, root string, measurement *cacheMeasurement) (map[string]bool, error) {
	entries, err := os.ReadDir(cachePins(root))
	if err != nil {
		return nil, err
	}
	targets := make(map[string]bool)
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !entry.Type().IsRegular() || strings.HasPrefix(entry.Name(), ".") {
			continue
		}
		path := filepath.Join(cachePins(root), entry.Name())
		var pin cachePin
		if err := readJSON(path, &pin); err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, err
		}
		reason := "runner"
		if pin.PID <= 0 || !sameProcess(pin.Started, processStart(pin.PID)) {
			reason = cacheRunProtection(entry.Name(), pin.Groups)
		}
		if reason == "" && pin.Job != "" {
			reason = cachePinState(root, pin.Job, entry.Name())
		}
		row := cacheRunPin{Run: entry.Name(), Job: pin.Job, Target: pin.Target, Reason: reason}
		if reason != "" && reason != "terminal" {
			measurement.RunPins = append(measurement.RunPins, row)
			if pin.Target != "" {
				targets[pin.Target] = true
			}
		} else {
			measurement.expiredPinFiles = append(measurement.expiredPinFiles, path)
			measurement.ExpiredPins++
			if reason == "terminal" {
				measurement.ReleasedPins = append(measurement.ReleasedPins, row)
			}
		}
	}
	return targets, nil
}

func cachePinState(root, job, run string) string {
	dir, err := jobDir(root, job)
	if err != nil {
		return ""
	}
	var s status
	if _, err = readJobStatus(dir, &s); err != nil {
		if os.IsNotExist(err) {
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
	return "resumable"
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

// Bytes are logical sizes of registered entries at sizing time, before eviction.
// Maintenance examines pins only while trying to reclaim space. A run pin
// protects all package caches and, when set, one Cargo target.
type cacheMeasurement struct {
	AsOf                time.Time               `json:"as_of"`
	CategoryBytes       map[string]uint64       `json:"category_bytes"`
	Objects             *cacheObjectMeasurement `json:"objects,omitempty"`
	CheckedPins         bool                    `json:"checked_pins"`
	PinnedEntries       []pinnedCacheEntry      `json:"pinned_entries,omitempty"`
	RunPins             []cacheRunPin           `json:"run_pins,omitempty"`
	ReleasedPins        []cacheRunPin           `json:"released_terminal_run_pins,omitempty"`
	ExpiredPins         int                     `json:"expired_run_pins,omitempty"`
	OmittedEntries      int                     `json:"omitted_pinned_entries,omitempty"`
	OmittedRuns         int                     `json:"omitted_run_pins,omitempty"`
	OmittedReleasedPins int                     `json:"omitted_released_terminal_run_pins,omitempty"`
	expiredPinFiles     []string
}

type cacheObjectMeasurement struct {
	// These are logical file bytes with hard links counted once. Reclaimable
	// bytes require every link to be in an eligible cache entry. Reclaimed
	// bytes estimate the benefit using the link count observed during sizing.
	UniqueBytes      uint64 `json:"unique_bytes"`
	ProtectedBytes   uint64 `json:"protected_bytes"`
	ReclaimableBytes uint64 `json:"reclaimable_bytes"`
	ReclaimedBytes   uint64 `json:"reclaimed_bytes"`
}

type pinnedCacheEntry struct {
	Path   string `json:"path"`
	Bytes  uint64 `json:"bytes"`
	Source string `json:"source"`
}

type cacheRunPin struct {
	Run    string `json:"run_id"`
	Job    string `json:"job,omitempty"`
	Target string `json:"target,omitempty"`
	Reason string `json:"reason"`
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
	return total
}

func cacheCategory(path string) string {
	if rest, ok := strings.CutPrefix(path, "packages/"); ok {
		tool, _, _ := strings.Cut(rest, "/")
		return "packages/" + tool
	}
	return "cargo-target"
}

func maintainCaches(ctx context.Context, root string, host *hostConfig, afterRun bool) error {
	return coordinateCacheScan(ctx, root, host.cacheMaxBytes(host.diskStatus(root).total), afterRun,
		func() diskStatus { return host.diskStatus(root) }, trimCaches)
}

func coordinateCacheScan(ctx context.Context, root string, limit uint64, afterRun bool, probe func() diskStatus,
	trim func(context.Context, string, uint64, func() diskStatus) (diskStatus, error)) error {
	path, err := cacheLockPath(root)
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
	interval := time.Second
	if pressure || !afterRun {
		interval = diskRecoveryInterval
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
			expired = stamp.Measurement.expiredPinFiles
		}
		if stampErr := writeJSON(stampPath, stamp); stampErr != nil {
			err = errors.Join(err, stampErr)
		} else {
			// Keep pin cleanup evidence until the complete report is durable.
			// The scan still holds the maintenance lock during removal.
			for _, path := range expired {
				removeBestEffort(path)
			}
		}
	}
	return 0, err
}

type cacheCandidate struct {
	lastUsed      time.Time
	path          string
	lease         string
	identity      string
	bytes         uint64
	unsharedBytes uint64
	shared        map[cacheFileID]cacheFileLinks
}

type cacheFileID struct {
	volume uint64
	index  uint64
}

type cacheFileLinks struct {
	bytes uint64
	links uint64 // Link count on the filesystem.
	seen  uint64 // Links counted within the scanned cache trees.
}

func cacheCandidates(cache *os.Root, root string) ([]cacheCandidate, error) {
	var candidates []cacheCandidate
	add := func(path, lease string) error {
		var registered cacheIdentity
		if err := readJSON(cacheRecord(root, path), &registered); err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		for parent := path; parent != "."; parent = filepath.Dir(parent) {
			info, err := cache.Lstat(parent)
			if os.IsNotExist(err) || (err == nil && !cacheDirectory(info)) {
				return nil
			}
			if err != nil {
				return err
			}
		}
		key, err := jobDirectoryKey(filepath.Join(cache.Name(), path))
		if err != nil {
			return err
		}
		if key != registered.Directory || registered.Nonce == "" {
			return nil
		}
		marker, err := cache.ReadFile(filepath.Join(path, cacheIdentityFile))
		if os.IsNotExist(err) || (err == nil && string(marker) != registered.Nonce) {
			return nil
		}
		if err != nil {
			return err
		}
		info, err := cache.Lstat(path)
		if err == nil {
			candidates = append(candidates, cacheCandidate{path: filepath.ToSlash(path), lease: lease, identity: registered.Directory, lastUsed: info.ModTime()})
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
			if err = add(filepath.Join("cargo-target", key), cargoTargetLease(root, key)); err != nil {
				return nil, err
			}
		}
	}
	lease := filepath.Join(packageCachePath(root), ".lease")
	for _, pkg := range packageCaches {
		if pkg.dir != "cargo" {
			if err = add(filepath.Join("packages", pkg.dir), lease); err != nil {
				return nil, err
			}
		}
	}
	// Leave credentials, binaries, configuration and locks in CARGO_HOME.
	for _, group := range cargoDownloads {
		for _, name := range group.children {
			if err = add(filepath.Join("packages", "cargo", group.dir, name), lease); err != nil {
				return nil, err
			}
		}
	}
	return candidates, nil
}

func trimCaches(ctx context.Context, root string, limit uint64, probe func() diskStatus) (diskStatus, error) {
	return trimCacheTrees(ctx, root, limit, probe, cacheMountID)
}

func trimCacheTrees(ctx context.Context, root string, limit uint64, probe func() diskStatus, mountID func(*os.File) (uint64, error)) (diskStatus, error) {
	state, err := os.OpenRoot(root)
	if err != nil {
		return diskStatus{}, err
	}
	defer closeBestEffort(state)
	info, err := state.Lstat("cache")
	if err != nil {
		return diskStatus{}, err
	}
	if !cacheDirectory(info) {
		return probe(), nil
	}
	cache, err := state.OpenRoot("cache")
	if err != nil {
		return diskStatus{}, err
	}
	defer closeBestEffort(cache)
	mount, err := rootedMount(state, ".", mountID)
	if err != nil {
		return diskStatus{}, err
	}
	if id, mountErr := rootedMount(cache, ".", mountID); mountErr != nil || mount != id {
		return probe(), mountErr
	}
	candidates, err := cacheCandidates(cache, root)
	if err != nil {
		return diskStatus{}, err
	}
	var incomplete bool
	measurement := &cacheMeasurement{CategoryBytes: make(map[string]uint64)}
	var total uint64
	shared := make(map[cacheFileID]cacheFileLinks)
	for i := range candidates {
		row := &candidates[i]
		partial, sizeErr := sizeCacheTree(ctx, cache, row, mount, mountID)
		incomplete = incomplete || partial
		if sizeErr != nil {
			if errors.Is(sizeErr, errUnsafeCacheTree) || errors.Is(sizeErr, fs.ErrNotExist) {
				row.lease = ""
				continue
			}
			return diskStatus{}, sizeErr
		}
		total += row.unsharedBytes
		measurement.CategoryBytes[cacheCategory(row.path)] += row.bytes
		for id, object := range row.shared {
			all := shared[id]
			if all.seen > 0 && (all.bytes != object.bytes || all.links != object.links) {
				incomplete = true
			}
			all.bytes, all.links = max(all.bytes, object.bytes), max(all.links, object.links)
			all.seen += object.seen
			shared[id] = all
		}
	}
	for _, object := range shared {
		if object.seen > object.links {
			incomplete = true
		}
		total += object.bytes
	}
	sort.SliceStable(candidates, func(i, j int) bool {
		return candidates[i].lastUsed.Before(candidates[j].lastUsed)
	})
	objects := cacheObjectMeasurement{UniqueBytes: total}
	measurement.Objects = &objects
	disk := probe()
	targetsPinned, err := scanCachePins(ctx, root, measurement)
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
		if err := ctx.Err(); err != nil {
			return disk, err
		}
		row := &candidates[i]
		if row.lease == "" || row.bytes == 0 && !disk.belowMinimum() {
			continue
		}
		source, err := cacheProtection(*row, targetsPinned, len(measurement.RunPins) > 0)
		if err != nil {
			return disk, err
		}
		if source == "missing_lease" {
			row.lease = ""
			continue
		}
		if source != "" {
			measurement.PinnedEntries = append(measurement.PinnedEntries, pinnedCacheEntry{row.path, row.bytes, source})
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
		if err := ctx.Err(); err != nil {
			return disk, err
		}
		if row.lease == "" || (row.bytes == 0 && !disk.belowMinimum()) {
			continue
		}
		// Recheck the lease at the removal boundary even if the entry was
		// eligible when collecting the report.
		lease, err := lockPath(row.lease, 0)
		if os.IsNotExist(err) {
			incomplete = true
			continue
		}
		if err != nil {
			return disk, err
		}
		if lease == nil {
			incomplete = true
			continue
		}
		err = removeCacheTree(ctx, cache, filepath.FromSlash(row.path), row.identity, mount, mountID, row.path == "packages/"+goModuleCacheDir)
		closeBestEffort(lease)
		if errors.Is(err, errUnsafeCacheTree) {
			incomplete = true
			continue
		}
		if err != nil {
			return disk, err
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
	disk.cacheMeasurement = measurement
	disk.cacheScanIncomplete = incomplete
	return disk, nil
}

func cacheProtection(row cacheCandidate, targets map[string]bool, packagesPinned bool) (string, error) {
	target, cargo := strings.CutPrefix(row.path, "cargo-target/")
	if cargo && targets[target] || !cargo && packagesPinned {
		return "run_pin", nil
	}
	lease, err := lockPath(row.lease, 0)
	if os.IsNotExist(err) {
		return "missing_lease", nil
	}
	if err != nil {
		return "", err
	}
	if lease == nil {
		return "held_lease", nil
	}
	closeBestEffort(lease)
	return "", nil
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
			id, links, err := cacheFileLinkCount(cache, path, info)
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
			if links > 1 {
				if row.shared == nil {
					row.shared = make(map[cacheFileID]cacheFileLinks)
				}
				object := row.shared[id]
				if object.seen > 0 && (object.bytes != size || object.links != links) {
					incomplete = true
				}
				if object.seen == 0 {
					object.bytes, object.links = size, links
				}
				object.seen++
				row.shared[id] = object
				size = object.bytes
			} else {
				row.unsharedBytes += size
			}
			row.bytes += size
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
