package main

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/djylb/timeshim"
)

const reclaimTestKey = "project/repo"

func prepareCargoCacheReclaimFixture(t *testing.T, root string, registered bool) string {
	t.Helper()
	guard, err := lockCachePublication(t.Context(), root)
	if err != nil {
		t.Fatal(err)
	}
	defer closeBestEffort(guard)
	rel := filepath.Join("cargo-target", filepath.FromSlash(reclaimTestKey))
	dir := filepath.Join(root, "cache", rel)
	if err = os.MkdirAll(filepath.Dir(dir), 0700); err != nil {
		t.Fatal(err)
	}
	if registered {
		if err = prepareCacheEntry(root, rel); err != nil {
			t.Fatal(err)
		}
		if err = replaceCargoCacheReclaimFixture(dir, t); err != nil {
			t.Fatal(err)
		}
	} else if err = os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(dir, "artifact"), []byte("cold cache"), 0600); err != nil {
		t.Fatal(err)
	}
	lease, err := shareCache(cargoTargetLease(root, reclaimTestKey))
	if err != nil {
		t.Fatal(err)
	}
	closeBestEffort(lease)
	return dir
}

func replaceCargoCacheReclaimFixture(dir string, t *testing.T) error {
	t.Helper()
	marker, err := os.ReadFile(filepath.Join(dir, cacheIdentityFile))
	if err != nil {
		return err
	}
	// Keep the old inode allocated so the fixture guarantees a new identity.
	if err = os.Rename(dir, filepath.Join(t.TempDir(), "previous")); err != nil {
		return err
	}
	if err = os.Mkdir(dir, 0700); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, cacheIdentityFile), marker, 0600)
}

func TestCargoCacheReclaimThroughCLI(t *testing.T) {
	f := newControllerFixture(t)
	root := os.Getenv("CXRUN_STATE")
	dir := prepareCargoCacheReclaimFixture(t, root, true)
	sibling := filepath.Join(filepath.Dir(dir), "untouched")
	if err := os.WriteFile(sibling, []byte("other cache data"), 0600); err != nil {
		t.Fatal(err)
	}
	var preview cargoCacheReclaimView
	if err := json.Unmarshal(cliOutput(t, 0, nil, f.cx, "host", "local", "--cache-reclaim", reclaimTestKey), &preview); err != nil {
		t.Fatal(err)
	}
	if preview.Status != "preview" || preview.Reason != "identity_mismatch" || preview.Token == "" || preview.ExpiresAt.IsZero() {
		t.Fatalf("preview = %+v", preview)
	}
	if _, err := os.Stat(filepath.Join(dir, "artifact")); err != nil {
		t.Fatalf("preview touched the artifact: %v", err)
	}
	var result cargoCacheReclaimView
	if err := json.Unmarshal(cliOutput(t, 0, nil, f.cx, "host", "local", "--cache-reclaim", reclaimTestKey, "--cache-token", preview.Token), &result); err != nil {
		t.Fatal(err)
	}
	if result.Status != "reclaimed" || result.Path != preview.Path {
		t.Fatalf("result = %+v", result)
	}
	if _, err := os.Stat(dir); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("confirmed cache still exists: %v", err)
	}
	if data, err := os.ReadFile(sibling); err != nil || string(data) != "other cache data" {
		t.Fatalf("reclaim touched other cache data: %q, %v", data, err)
	}
	if _, err := reclaimCargoCache(t.Context(), root, reclaimTestKey, preview.Token); err == nil {
		t.Fatal("reclaimed the same cache twice")
	}
}

func TestCargoCacheReclaimRejectsUnsafeTargets(t *testing.T) {
	for _, test := range []struct {
		name, reason string
	}{
		{"expired", "expired"},
		{"replaced", "target changed"},
		{"lease", "held_lease"},
		{"pin", "run_pin"},
		{"unregistered", "unregistered"},
		{"marker", "nonce_mismatch"},
	} {
		t.Run(test.name, func(t *testing.T) {
			root := t.TempDir()
			dir := prepareCargoCacheReclaimFixture(t, root, test.name != "unregistered")
			clock := timeshim.NewFake(time.Unix(1000, 0))
			ctx := clockContext(t.Context(), clock)
			preview, err := reclaimCargoCache(ctx, root, reclaimTestKey, "")
			if err != nil {
				t.Fatal(err)
			}
			token := preview.Token
			if test.name == "unregistered" {
				if preview.Status != "blocked" || preview.Reason != "unregistered" || token != "" {
					t.Fatalf("unregistered preview = %+v", preview)
				}
				token = "1600." + strings.Repeat("0", 64)
			} else if token == "" {
				t.Fatalf("missing preview token: %+v", preview)
			}
			switch test.name {
			case "expired":
				clock.Advance(cacheReclaimTTL)
			case "replaced":
				if err := replaceCargoCacheReclaimFixture(dir, t); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(dir, "artifact"), []byte("cold cache"), 0600); err != nil {
					t.Fatal(err)
				}
			case "lease":
				lease, err := shareCache(cargoTargetLease(root, reclaimTestKey))
				if err != nil {
					t.Fatal(err)
				}
				defer closeBestEffort(lease)
			case "pin":
				pid := os.Getpid()
				pin := cachePin{Target: reclaimTestKey, PID: pid, Started: processStart(pid)}
				if err := writeJSON(filepath.Join(cachePins(root), "reclaim-run"), pin); err != nil {
					t.Fatal(err)
				}
			case "marker":
				if err := os.WriteFile(filepath.Join(dir, cacheIdentityFile), []byte("different nonce"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := reclaimCargoCache(ctx, root, reclaimTestKey, token); err == nil || !strings.Contains(err.Error(), test.reason) {
				t.Fatalf("reclaim error = %v, want %q", err, test.reason)
			}
			if data, err := os.ReadFile(filepath.Join(dir, "artifact")); err != nil || string(data) != "cold cache" {
				t.Fatalf("rejected reclaim touched the cache: %q, %v", data, err)
			}
		})
	}
}
