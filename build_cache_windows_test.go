package main

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/windows"
)

func TestWindowsCacheFileMetadataWithExclusiveDataHandle(t *testing.T) {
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
	first, err := cacheFileMetadata(root, "source", nil)
	if err != nil || first.links != 2 || !first.allocationKnown {
		t.Fatalf("metadata for exclusively opened file: %+v, err=%v", first, err)
	}
	second, err := cacheFileMetadata(root, "shared", nil)
	if err != nil || first != second {
		t.Fatalf("metadata for second link: got %+v, want %+v, err=%v", second, first, err)
	}
}

func TestWindowsCacheFileMetadataForSparseFile(t *testing.T) {
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer closeBestEffort(root)
	file, err := root.OpenFile("sparse", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer closeBestEffort(file)
	var returned uint32
	if err = windows.DeviceIoControl(windows.Handle(file.Fd()), windows.FSCTL_SET_SPARSE, nil, 0, nil, 0, &returned, nil); err != nil {
		if errors.Is(err, windows.ERROR_INVALID_FUNCTION) || errors.Is(err, windows.ERROR_NOT_SUPPORTED) {
			t.Skipf("temp volume does not support sparse files: %v", err)
		}
		t.Fatal(err)
	}
	const logicalSize = 8 << 20
	if _, err = file.WriteAt([]byte{'x'}, logicalSize-1); err != nil {
		t.Fatal(err)
	}
	if err = file.Sync(); err != nil {
		t.Fatal(err)
	}
	metadata, err := cacheFileMetadata(root, "sparse", nil)
	if err != nil || !metadata.allocationKnown || metadata.allocated == 0 || metadata.allocated >= logicalSize {
		t.Fatalf("metadata for %d-byte sparse file: %+v, err=%v", logicalSize, metadata, err)
	}
}
