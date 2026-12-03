package main

import (
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/windows"
)

func TestWindowsCacheFileLinkCountWithExclusiveDataHandle(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer closeBestEffort(root)
	source := filepath.Join(dir, "source")
	if err = os.WriteFile(source, []byte("cache object"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = os.Link(source, filepath.Join(dir, "shared")); err != nil {
		t.Fatal(err)
	}
	name, err := windows.UTF16PtrFromString(source)
	if err != nil {
		t.Fatal(err)
	}
	handle, err := windows.CreateFile(name, windows.GENERIC_READ, 0, nil, windows.OPEN_EXISTING, windows.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = windows.CloseHandle(handle) }()
	sourceID, links, err := cacheFileLinkCount(root, "source", nil)
	if err != nil || links != 2 {
		t.Fatalf("metadata for exclusively opened file: links=%d, err=%v", links, err)
	}
	sharedID, links, err := cacheFileLinkCount(root, "shared", nil)
	if err != nil || links != 2 || sharedID != sourceID {
		t.Fatalf("metadata for second link: id=%v, links=%d, err=%v", sharedID, links, err)
	}
}
