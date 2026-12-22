package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestCleanUserGoCache(t *testing.T) {
	ctx, cancel := fixtureContext(t)
	defer cancel()
	cache := t.TempDir()
	entry := filepath.Join(cache, "00", "0011-a")
	snapWriteTest(t, entry, "cached output")
	t.Setenv("GOCACHE", cache)
	reset := func() { userGoCacheCleaned.at = time.Time{} }

	// A cache inside cx's state root belongs to cache maintenance.
	reset()
	if cleaned, err := cleanUserGoCache(ctx, filepath.Dir(cache)); err != nil || cleaned != "" {
		t.Fatalf("cleaned cx-managed cache: %q %v", cleaned, err)
	}
	// So does one that belongs to another state root.
	identity := filepath.Join(cache, cacheIdentityFile)
	snapWriteTest(t, identity, "id")
	reset()
	if cleaned, err := cleanUserGoCache(ctx, t.TempDir()); err != nil || cleaned != "" {
		t.Fatalf("cleaned another root's partition: %q %v", cleaned, err)
	}
	if _, err := os.Stat(entry); err != nil {
		t.Fatalf("partition entry removed: %v", err)
	}
	if err := os.Remove(identity); err != nil {
		t.Fatal(err)
	}
	reset()
	if cleaned, err := cleanUserGoCache(ctx, t.TempDir()); err != nil || cleaned != cache {
		t.Fatalf("cleanup: %q %v", cleaned, err)
	}
	if _, err := os.Stat(entry); !os.IsNotExist(err) {
		t.Fatalf("cache entry remains: %v", err)
	}
	// A second pass within the interval does nothing.
	if cleaned, err := cleanUserGoCache(ctx, t.TempDir()); err != nil || cleaned != "" {
		t.Fatalf("repeat cleanup: %q %v", cleaned, err)
	}
}
