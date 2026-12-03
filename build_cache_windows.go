package main

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"unsafe"

	"golang.org/x/sys/windows"
)

func cacheDirectory(info os.FileInfo) bool {
	return info.IsDir() && info.Sys().(*syscall.Win32FileAttributeData).FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT == 0
}

func cacheMountID(f *os.File) (uint64, error) {
	var info windows.ByHandleFileInformation
	err := windows.GetFileInformationByHandle(windows.Handle(f.Fd()), &info)
	return uint64(info.VolumeSerialNumber), err
}

func cacheFileLinkCount(root *os.Root, path string, _ os.FileInfo) (cacheFileID, uint64, error) {
	parent, err := root.Open(filepath.Dir(path))
	if err != nil {
		return cacheFileID{}, 0, err
	}
	defer closeBestEffort(parent)
	name, err := windows.NewNTUnicodeString(filepath.Base(path))
	if err != nil {
		return cacheFileID{}, 0, err
	}
	// Anchor the metadata open inside the cache and leave the final reparse
	// point unresolved if a build replaced the file while it was being sized.
	attrs := windows.OBJECT_ATTRIBUTES{
		RootDirectory: windows.Handle(parent.Fd()), ObjectName: name, Attributes: windows.OBJ_CASE_INSENSITIVE,
	}
	attrs.Length = uint32(unsafe.Sizeof(attrs))
	var handle windows.Handle
	if err = windows.NtCreateFile(&handle, windows.FILE_READ_ATTRIBUTES, &attrs, &windows.IO_STATUS_BLOCK{}, nil, 0,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, windows.FILE_OPEN,
		windows.FILE_NON_DIRECTORY_FILE|windows.FILE_OPEN_REPARSE_POINT, 0, 0); err != nil {
		if status, ok := errors.AsType[windows.NTStatus](err); ok {
			err = status.Errno()
		}
		return cacheFileID{}, 0, err
	}
	defer func() { _ = windows.CloseHandle(handle) }()
	var info windows.ByHandleFileInformation
	if err = windows.GetFileInformationByHandle(handle, &info); err != nil {
		return cacheFileID{}, 0, err
	}
	if info.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 {
		return cacheFileID{}, 0, errUnsafeCacheTree
	}
	id := cacheFileID{uint64(info.VolumeSerialNumber), uint64(info.FileIndexHigh)<<32 | uint64(info.FileIndexLow)}
	return id, uint64(info.NumberOfLinks), nil
}

func cacheProcessGroup(*exec.Cmd) int { return 0 }

func cacheRunProtection(run string, _ []int) string {
	job, err := openTrackedJob(run, jobQuery)
	if err == nil {
		var counts struct {
			Times      [4]int64
			PageFaults uint32
			Processes  uint32
			Active     uint32
			Terminated uint32
		}
		err = windows.QueryInformationJobObject(job, windows.JobObjectBasicAccountingInformation,
			uintptr(unsafe.Pointer(&counts)), uint32(unsafe.Sizeof(counts)), nil)
		_ = windows.CloseHandle(job)
		if err != nil {
			return "process_visibility_unknown"
		}
		if counts.Active != 0 {
			return "payload"
		}
	} else if !errors.Is(err, windows.ERROR_FILE_NOT_FOUND) {
		return "process_visibility_unknown"
	}

	// Closing the last handle removes the job's name even while members
	// survive. A resumed runner can also create a new object with that name.
	view := inventory{}
	for _, p := range scanProcesses(run, &view) {
		if p.Marked {
			return "payload"
		}
	}
	if view.scanErr != nil {
		return "process_visibility_unknown"
	}
	return ""
}

// LockFileEx locks belong to the locking process. The named job object
// and run marker extend cache protection to surviving descendants.
func inheritCacheLeases(*exec.Cmd, []*os.File) {}
