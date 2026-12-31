package main

import (
	"bytes"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

// /proc stat field 22 counts ticks since boot (not subject to wall-clock adjustments).
func procStat(pid int) (p process) {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return
	}
	end := bytes.LastIndexByte(b, ')')
	if end < 0 {
		return
	}
	f := strings.Fields(string(b[end+1:]))
	if len(f) < 20 || f[0] == "Z" || f[0] == "X" {
		return
	}
	p.Start, _ = strconv.ParseUint(f[19], 10, 64)
	// Fields 14 and 15 are user and system time in USER_HZ ticks, 100 on Linux.
	utime, _ := strconv.ParseUint(f[11], 10, 64)
	stime, _ := strconv.ParseUint(f[12], 10, 64)
	p.cpu = time.Duration(utime+stime) * 10 * time.Millisecond
	p.PPID, _ = strconv.Atoi(f[1])
	p.PID = pid
	return
}
func processStart(pid int) uint64 { return procStat(pid).Start }

// kthreadd is the parent of every kernel thread. Those never have an environment or arguments.
const kthreadd = 2

func scanProcess(pid int, run string) process {
	p := procStat(pid)
	if p.Start == 0 {
		return p
	}
	prefix := "/proc/" + strconv.Itoa(pid) + "/"
	var env, b []byte
	for range 3 {
		var err error
		env, err = os.ReadFile(prefix + "environ")
		p.Unreadable = err != nil && !os.IsNotExist(err)
		b, _ = os.ReadFile(prefix + "cmdline")
		if err != nil || len(env) != 0 && env[len(env)-1] == 0 {
			break
		}
		// Exec empties the environment or cuts a read of it short. It hides the
		// arguments too; if they are back, read the environment again.
		if len(b) == 0 {
			p.execing = pid != kthreadd && p.PPID != kthreadd
			break
		}
	}
	p.Marked = marked(env, run)
	p.Command = strings.ReplaceAll(strings.TrimRight(string(b), "\x00"), "\x00", " ")
	return p
}

func scanProcesses(run string, v *inventory) map[int]process {
	m := map[int]process{}
	d, err := os.ReadDir("/proc")
	if err != nil {
		v.scanErr = err
		v.Warning = err.Error()
		return m
	}
	for _, e := range d {
		pid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		p := scanProcess(pid, run)
		if p.Start == 0 {
			continue
		}
		if p.Unreadable {
			v.Unreadable++
		}
		if sameProcess(p.Start, processStart(pid)) {
			m[pid] = p
		}
	}
	return m
}
func signalMember(p process, force bool, run string) error {
	fd, err := unix.PidfdOpen(p.PID, 0)
	if err == nil {
		defer func() { _ = unix.Close(fd) }()
	} else if err != unix.ENOSYS && err != unix.EINVAL {
		return err
	}
	if !sameProcess(p.Start, processStart(p.PID)) {
		return os.ErrProcessDone
	}
	env, err := os.ReadFile(fmt.Sprintf("/proc/%d/environ", p.PID))
	if err != nil {
		return err
	}
	if !marked(env, run) {
		return os.ErrPermission
	}
	if fd >= 0 {
		return unix.PidfdSendSignal(fd, unixSignal(force), nil, 0)
	}
	if !sameProcess(p.Start, processStart(p.PID)) {
		return os.ErrProcessDone
	}
	return unix.Kill(p.PID, unixSignal(force))
}

// fillCPU is a no-op: the process scan already reads CPU time.
func fillCPU([]process) error { return nil }
