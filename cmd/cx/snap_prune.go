package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

// Snapshot pruning removes snapshots that no job record on this machine
// refers to. A snapshot is live while any controller record (submission,
// refresh, downloaded result, cached listing) or any local job names its ID,
// so cleaning a job with cx clean is what releases its snapshots. Manifests
// younger than the grace period are always kept, which covers a submission
// that has frozen a snapshot but not yet recorded it.

const snapshotPruneGrace = 24 * time.Hour

// snapshotTouchDir holds one file per frozen commit, touched under the mirror
// lock whenever a freeze or publish (re)creates its ref. The manifest naming
// that commit is written after the lock is released; a recent touch keeps the
// ref until then.
const snapshotTouchDir = "cx-touched"

var snapshotIDPattern = regexp.MustCompile(`[0-9a-f]{64}`)

type snapshotPruneReport struct {
	Apply           bool     `json:"apply"`
	LiveManifests   int      `json:"live_manifests"`
	PrunedManifests int      `json:"pruned_manifests"`
	PrunedRefs      int      `json:"pruned_refs"`
	RemovedMirrors  int      `json:"removed_mirrors"`
	BytesBefore     int64    `json:"bytes_before"`
	BytesAfter      int64    `json:"bytes_after,omitempty"`
	Warnings        []string `json:"warnings,omitempty"`
}

func touchSnapshotRef(bare, oid string) error {
	dir := filepath.Join(bare, snapshotTouchDir)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	path := filepath.Join(dir, oid)
	now := time.Now()
	if err := os.Chtimes(path, now, now); err == nil || !os.IsNotExist(err) {
		return err
	}
	f, err := openJobFile(path, jobFileAppendCreate)
	if err != nil {
		return err
	}
	return f.Close()
}

func recentlyTouched(bare, oid string, cutoff time.Time) bool {
	st, err := os.Stat(filepath.Join(bare, snapshotTouchDir, oid))
	return err == nil && st.ModTime().After(cutoff)
}

// snapshotReferences collects every manifest ID named by a record under the
// given roots. Text matching keeps every way a record can name a snapshot
// live without listing its fields; an unrelated hex string only keeps more.
func snapshotReferences(ctx context.Context, ids map[string]bool, roots []string, skip func(string) bool) (map[string]bool, error) {
	live := map[string]bool{}
	for _, root := range roots {
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				if os.IsNotExist(err) || errors.Is(err, fs.ErrPermission) {
					return nil
				}
				return err
			}
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			if d.IsDir() {
				if path != root && skip(path) {
					return filepath.SkipDir
				}
				return nil
			}
			name := d.Name()
			if !d.Type().IsRegular() || !strings.HasSuffix(name, ".json") && !strings.HasSuffix(name, ".jsonl") && !strings.HasPrefix(name, refreshRequestPrefix) {
				return nil
			}
			f, err := openJobFile(path, jobFileRead)
			if err != nil {
				if os.IsNotExist(err) {
					return nil
				}
				return err
			}
			defer closeBestEffort(f)
			s := bufio.NewScanner(f)
			s.Buffer(make([]byte, 64*1024), 1<<30)
			for s.Scan() {
				for _, id := range snapshotIDPattern.FindAll(s.Bytes(), -1) {
					if ids[string(id)] {
						live[string(id)] = true
					}
				}
			}
			return s.Err()
		})
		if err != nil {
			return nil, err
		}
	}
	return live, nil
}

func pruneSnapshots(ctx context.Context, apply bool, grace time.Duration) (snapshotPruneReport, error) {
	report := snapshotPruneReport{Apply: apply}
	store, err := snapStore()
	if err != nil {
		return report, err
	}
	started := time.Now()
	cutoff := started.Add(-grace)
	entries, err := os.ReadDir(filepath.Join(store, "manifests"))
	if err != nil && !os.IsNotExist(err) {
		return report, err
	}
	ids := map[string]bool{}
	recent := map[string]bool{}
	for _, e := range entries {
		id, ok := strings.CutSuffix(e.Name(), ".json")
		if !ok || !snapHex(id, 64) {
			continue
		}
		ids[id] = true
		if info, infoErr := e.Info(); infoErr == nil && info.ModTime().After(cutoff) {
			recent[id] = true
		}
	}

	var roots []string
	if cache, cacheErr := controllerCacheRoot(); cacheErr == nil {
		roots = append(roots, cache)
	}
	state, err := stateRoot()
	if err != nil {
		return report, err
	}
	roots = append(roots, state)
	storeAbs, _ := filepath.Abs(store)
	live, err := snapshotReferences(ctx, ids, roots, func(dir string) bool {
		if abs, _ := filepath.Abs(dir); abs == storeAbs {
			return true
		}
		// Checkouts, scratch files and caches are not records.
		switch filepath.Base(dir) {
		case "work", jobTempDir, "cache", "repos", ".git", "node_modules", "target":
			return true
		}
		return false
	})
	if err != nil {
		return report, err
	}
	for id := range recent {
		live[id] = true
	}
	report.LiveManifests = len(live)

	// Commits each mirror must keep, and the ones only dead manifests name.
	keep := map[string]map[string]bool{}
	drop := map[string]map[string]bool{}
	add := func(m map[string]map[string]bool, bare, oid string) {
		if oid == "" {
			return
		}
		if m[bare] == nil {
			m[bare] = map[string]bool{}
		}
		m[bare][oid] = true
	}
	var dead []string
	deadRefs := map[string][][2]string{}
	for id := range ids {
		m, _, loadErr := snapManifest(store, id)
		if loadErr != nil {
			if live[id] {
				report.Warnings = append(report.Warnings, fmt.Sprintf("live manifest %s: %v", id, loadErr))
			}
			continue
		}
		target := drop
		if live[id] {
			target = keep
		} else {
			dead = append(dead, id)
		}
		for _, r := range m.Repositories {
			add(target, r.bare(store), r.OID)
			add(target, r.bare(store), r.Base)
			if !live[id] {
				deadRefs[id] = append(deadRefs[id], [2]string{r.bare(store), r.OID}, [2]string{r.bare(store), r.Base})
			}
		}
	}
	slices.Sort(dead)

	mirrors, err := filepath.Glob(filepath.Join(store, "repos", "*.git"))
	if err != nil {
		return report, err
	}
	for _, bare := range mirrors {
		size, _ := treeSize(bare)
		report.BytesBefore += size
	}
	// held lists refs a dead manifest names that stay for now: recently
	// touched, or in a mirror that could not be pruned. Their manifests stay
	// too, so a later prune can still find the refs.
	held := map[[2]string]bool{}
	for _, bare := range mirrors {
		if err = pruneSnapshotMirror(ctx, bare, keep[bare], drop[bare], cutoff, apply, &report, held); err != nil {
			report.Warnings = append(report.Warnings, fmt.Sprintf("%s: %v", filepath.Base(bare), err))
			for oid := range drop[bare] {
				held[[2]string{bare, oid}] = true
			}
		}
	}
	dead = slices.DeleteFunc(dead, func(id string) bool {
		return slices.ContainsFunc(deadRefs[id], func(ref [2]string) bool { return held[ref] })
	})
	report.PrunedManifests = len(dead)
	if apply {
		for _, id := range dead {
			if err = os.Remove(filepath.Join(store, "manifests", id+".json")); err != nil && !os.IsNotExist(err) {
				report.Warnings = append(report.Warnings, err.Error())
			}
		}
		for _, bare := range mirrors {
			size, _ := treeSize(bare)
			report.BytesAfter += size
		}
	}
	return report, nil
}

// pruneSnapshotMirror drops refs that only dead manifests name, under the
// mirror lock that freezes and publishes also hold. A mirror left with no
// refs is removed; otherwise git gc reclaims the unreachable objects.
func pruneSnapshotMirror(ctx context.Context, bare string, keep, drop map[string]bool, cutoff time.Time, apply bool, report *snapshotPruneReport, held map[[2]string]bool) error {
	if len(drop) == 0 {
		return nil
	}
	lock, err := lockUntilFor(ctx, bare+".lock", time.Minute)
	if err != nil {
		return err
	}
	defer closeBestEffort(lock)
	g := snapGit{ctx: ctx, dir: bare}
	out, err := g.get("for-each-ref", "--format=%(refname)", "refs/snapshots/")
	if err != nil {
		return err
	}
	var remaining int
	var stdin strings.Builder
	var removed []string
	for _, ref := range strings.Fields(out) {
		oid := strings.TrimPrefix(ref, "refs/snapshots/")
		if !drop[oid] || keep[oid] {
			remaining++
			continue
		}
		if recentlyTouched(bare, oid, cutoff) {
			held[[2]string{bare, oid}] = true
			remaining++
			continue
		}
		stdin.WriteString("delete " + ref + "\n")
		removed = append(removed, oid)
	}
	report.PrunedRefs += len(removed)
	if !apply || len(removed) == 0 {
		if remaining == 0 && len(removed) > 0 {
			report.RemovedMirrors++
		}
		return nil
	}
	if remaining == 0 {
		report.RemovedMirrors++
		// Keep the lock file in place: a waiting freeze recreates the mirror.
		return os.RemoveAll(bare)
	}
	if _, err = g.input([]byte(stdin.String()), "update-ref", "--stdin"); err != nil {
		return err
	}
	for _, oid := range removed {
		removeBestEffort(filepath.Join(bare, snapshotTouchDir, oid))
	}
	// Refs and worktree HEADs that remain keep their objects; the lock keeps
	// concurrent fetches out.
	_, err = g.get("-c", "gc.cruftPacks=false", "gc", "--quiet", "--prune=now")
	return err
}

func treeSize(root string) (int64, error) {
	var total int64
	err := filepath.WalkDir(root, func(_ string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.Type().IsRegular() {
			if info, infoErr := d.Info(); infoErr == nil {
				total += info.Size()
			}
		}
		return nil
	})
	return total, err
}

func ctlSnapshotPrune(ctx context.Context, a []string) error {
	apply := false
	asJSON := false
	grace := snapshotPruneGrace
	for i := 0; i < len(a); i++ {
		switch a[i] {
		case "--apply":
			apply = true
		case "--json":
			asJSON = true
		case "--keep-recent":
			if i+1 == len(a) {
				return ctlUsage("snapshot-prune", errors.New("--keep-recent requires a duration"))
			}
			d, err := time.ParseDuration(a[i+1])
			if err != nil || d < 0 {
				return ctlUsage("snapshot-prune", fmt.Errorf("invalid --keep-recent %q", a[i+1]))
			}
			grace = d
			i++
		default:
			if isHelp(a[i]) {
				return ctlUsage("snapshot-prune", flag.ErrHelp)
			}
			return ctlUsage("snapshot-prune", fmt.Errorf("unexpected argument %q", a[i]))
		}
	}
	report, err := pruneSnapshots(ctx, apply, grace)
	if err != nil {
		return err
	}
	for _, w := range report.Warnings {
		diagnosticf("cx snapshot prune: %s\n", w)
	}
	if asJSON {
		return json.NewEncoder(os.Stdout).Encode(report)
	}
	gib := func(n int64) string { return fmt.Sprintf("%.1f GiB", float64(n)/(1<<30)) }
	if !apply {
		fmt.Printf("%d snapshots in use; would remove %d unused snapshots, %d frozen commits and %d whole mirrors (mirrors now %s). Run again with --apply.\n",
			report.LiveManifests, report.PrunedManifests, report.PrunedRefs, report.RemovedMirrors, gib(report.BytesBefore))
		return nil
	}
	fmt.Printf("removed %d unused snapshots, %d frozen commits and %d whole mirrors; mirrors %s -> %s\n",
		report.PrunedManifests, report.PrunedRefs, report.RemovedMirrors, gib(report.BytesBefore), gib(report.BytesAfter))
	return nil
}
