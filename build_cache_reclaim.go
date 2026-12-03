package main

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"
)

const (
	cacheReclaimTTL   = 10 * time.Minute
	cacheReclaimLimit = 5 * time.Minute
)

type cargoCacheReclaimView struct {
	Path      string    `json:"path"`
	Status    string    `json:"status"`
	Reason    string    `json:"reason,omitempty"`
	Token     string    `json:"token,omitempty"`
	ExpiresAt time.Time `json:"expires_at,omitzero"`
}

func reclaimCargoCache(ctx context.Context, root, key, token string) (cargoCacheReclaimView, error) {
	var view cargoCacheReclaimView
	if runtime.GOOS == "windows" {
		key = strings.ToLower(key)
	}
	project, repo, ok := strings.Cut(key, "/")
	_, projectErr := jobPath("", strings.TrimPrefix(project, ".job-"))
	if !ok || projectErr != nil || !snapPath(repo) || strings.Contains(repo, "/") {
		return view, errors.New("expected a Cargo cache key PROJECT/REPO")
	}
	rel := filepath.Join("cargo-target", project, repo)
	view.Path = filepath.ToSlash(rel)
	var expiration int64
	if token != "" {
		deadline, digest, _ := strings.Cut(token, ".")
		var parseErr error
		expiration, parseErr = strconv.ParseInt(deadline, 10, 64)
		if parseErr != nil || !snapHex(digest, 64) {
			return view, errors.New("invalid cache reclaim token")
		}
		if statusTime(ctx) >= expiration {
			return view, errors.New("cache reclaim token expired; preview the target again")
		}
		if err := inspectNodeStateRoot(root); err != nil {
			return view, err
		}
		reclaimCtx, cancel := context.WithTimeout(ctx, cacheReclaimLimit)
		defer cancel()
		// This is the same lock the runner holds when publishing pins and
		// leases. Keep it through the last directory removal.
		guard, err := lockCaches(reclaimCtx, root)
		if err != nil {
			return view, err
		}
		defer closeBestEffort(guard)
		return reclaimCargoCacheTarget(reclaimCtx, root, rel, key, token, expiration, view)
	}
	return reclaimCargoCacheTarget(ctx, root, rel, key, "", 0, view)
}

func reclaimCargoCacheTarget(ctx context.Context, root, rel, key, token string, expiration int64, view cargoCacheReclaimView) (cargoCacheReclaimView, error) {
	cache, mount, err := openCacheTree(root, cacheMountID)
	if err != nil {
		return view, err
	}
	if cache == nil {
		return view, errUnsafeCacheTree
	}
	defer closeBestEffort(cache)
	leasePath := cargoTargetLease(root, key)
	row, err := loadCacheCandidate(cache, root, rel, leasePath, true)
	if err != nil {
		return view, err
	}
	if row.path == "" {
		return refuseCargoCacheReclaim(view, token, "not_found")
	}
	if row.unmanaged != "identity_mismatch" {
		if row.unmanaged != "" {
			return refuseCargoCacheReclaim(view, token, row.unmanaged)
		}
		return refuseCargoCacheReclaim(view, token, "identity_matches")
	}
	if token != "" && token != cargoCacheReclaimToken(row, mount, expiration) {
		return view, errors.New("cache reclaim target changed since preview; preview the target again")
	}

	pins, err := scanCachePins(ctx, root, &cacheMeasurement{})
	if err != nil {
		return view, err
	}
	reason, err := cacheProtection(row, pins)
	if err != nil {
		return view, err
	}
	if reason != "" {
		return refuseCargoCacheReclaim(view, token, reason)
	}
	// Preview probes the existing lease without creating one. Execution
	// takes it again and keeps it through revalidation and removal.
	if token != "" {
		lease, leaseErr := lockPath(leasePath, 0)
		if errors.Is(leaseErr, fs.ErrNotExist) {
			return refuseCargoCacheReclaim(view, token, "missing_lease")
		}
		if leaseErr != nil {
			return view, leaseErr
		}
		if lease == nil {
			return refuseCargoCacheReclaim(view, token, "held_lease")
		}
		defer closeBestEffort(lease)
		confirmed, confirmErr := loadCacheCandidate(cache, root, rel, leasePath, true)
		if confirmErr != nil {
			return view, confirmErr
		}
		if confirmed.unmanaged != "identity_mismatch" || cargoCacheReclaimToken(confirmed, mount, expiration) != token {
			return view, errors.New("cache reclaim target changed since preview; preview the target again")
		}
	}

	// Hold the project directory handle for final verification and deletion.
	// A bind mount of the same filesystem can still carry a different ID.
	for dir := filepath.Dir(rel); dir != "."; dir = filepath.Dir(dir) {
		id, mountErr := rootedMount(cache, dir, cacheMountID)
		if mountErr != nil {
			return view, mountErr
		}
		if id != mount {
			return view, errUnsafeCacheTree
		}
	}
	parent, err := cache.OpenRoot(filepath.Dir(rel))
	if err != nil {
		return view, err
	}
	defer closeBestEffort(parent)
	name := filepath.Base(rel)
	if err := verifyCargoCacheReclaim(parent, name, row, mount); err != nil {
		return view, err
	}
	if token == "" {
		expiration = statusTime(ctx) + int64(cacheReclaimTTL/time.Second)
		view.Status, view.Reason = "preview", row.unmanaged
		view.Token = cargoCacheReclaimToken(row, mount, expiration)
		view.ExpiresAt = time.Unix(expiration, 0).UTC()
		return view, nil
	}
	if statusTime(ctx) >= expiration {
		return view, errors.New("cache reclaim token expired; preview the target again")
	}
	if err := removeCacheTree(ctx, parent, name, row.identity, mount, cacheMountID, false); err != nil {
		return view, err
	}
	view.Status = "reclaimed"
	return view, nil
}

func cargoCacheReclaimToken(row cacheCandidate, mount uint64, expires int64) string {
	deadline := strconv.FormatInt(expires, 10)
	parts := []string{"cargo-cache-reclaim", row.path, row.identity, row.registration.Directory,
		row.registration.Nonce, strconv.FormatUint(mount, 10), deadline}
	return deadline + "." + snapSum([]byte(strings.Join(parts, "\x00")))
}

func refuseCargoCacheReclaim(view cargoCacheReclaimView, token, reason string) (cargoCacheReclaimView, error) {
	view.Status, view.Reason = "blocked", reason
	if token != "" {
		return view, fmt.Errorf("cannot reclaim %s: %s", view.Path, reason)
	}
	return view, nil
}

func verifyCargoCacheReclaim(parent *os.Root, name string, row cacheCandidate, mount uint64) error {
	info, err := parent.Lstat(name)
	if err != nil {
		return err
	}
	if !cacheDirectory(info) {
		return errUnsafeCacheTree
	}
	dir, err := parent.OpenRoot(name)
	if err != nil {
		return err
	}
	defer closeBestEffort(dir)
	f, err := dir.Open(".")
	if err != nil {
		return err
	}
	defer closeBestEffort(f)
	id, err := cacheMountID(f)
	if err != nil {
		return err
	}
	identity, err := jobDirectoryFileKey(f)
	if err != nil {
		return err
	}
	if id != mount || identity != row.identity {
		return errUnsafeCacheTree
	}
	markerInfo, err := dir.Lstat(cacheIdentityFile)
	if err != nil {
		return err
	}
	if !markerInfo.Mode().IsRegular() {
		return errUnsafeCacheTree
	}
	marker, err := dir.ReadFile(cacheIdentityFile)
	if err != nil {
		return err
	}
	if string(marker) != row.registration.Nonce {
		return errUnsafeCacheTree
	}
	return nil
}
