//go:build darwin || linux

package main

import (
	"math"
	"os"
	"os/exec"
	"slices"
	"syscall"
)

func cacheDirectory(info os.FileInfo) bool { return info.IsDir() }

func cacheFileMetadata(_ *os.Root, _ string, info os.FileInfo) (cacheFileInfo, error) {
	stat := info.Sys().(*syscall.Stat_t)
	metadata := cacheFileInfo{
		id:    cacheFileID{uint64(stat.Dev), stat.Ino},
		links: uint64(stat.Nlink),
	}
	// st_blocks uses 512-byte units on both Darwin and Linux.
	const blockBytes = 512
	if stat.Blocks >= 0 && uint64(stat.Blocks) <= math.MaxUint64/blockBytes {
		metadata.allocated = uint64(stat.Blocks) * blockBytes
		metadata.allocationKnown = true
	}
	return metadata, nil
}

func cacheProcessGroup(cmd *exec.Cmd) int { return cmd.Process.Pid }

func cacheRunProtection(run string, groups []int) string {
	view := inventory{}
	procs := scanProcesses(run, &view)
	if view.scanErr != nil {
		return "process_visibility_unknown" // Keep protection until process visibility returns.
	}
	for _, p := range procs {
		if p.Marked {
			return "payload"
		}
		if len(groups) > 0 {
			if group, err := syscall.Getpgid(p.PID); err == nil && slices.Contains(groups, group) {
				return "payload"
			}
		}
	}
	return ""
}

// flock follows the open file description shared by a runner and its child.
// This keeps a direct lease even if a subprocess clears its environment.
// Process pins are also needed for launchers that close inherited descriptors.
func inheritCacheLeases(cmd *exec.Cmd, leases []*os.File) {
	cmd.ExtraFiles = append(cmd.ExtraFiles, leases...)
}
