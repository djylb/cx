package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

func birth(k *unix.KinfoProc) uint64 { return uint64(k.Proc.P_starttime.Nano()) }
func processStart(pid int) uint64 {
	k, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	if err != nil || k.Proc.P_stat == 5 {
		return 0
	}
	return birth(k)
}

// KERN_PROCARGS2 contains argc, padded executable path, argv, then environ.
// Match only whole environment entries, never marker-like command arguments.
func darwinArgs(raw []byte, run string) (string, bool, bool) {
	if len(raw) < 4 {
		return "", false, false
	}
	argc := int(binary.NativeEndian.Uint32(raw))
	i := bytes.IndexByte(raw[4:], 0)
	if i < 0 {
		return "", false, false
	}
	rest := bytes.TrimLeft(raw[5+i:], "\x00")
	var argv []string
	for len(argv) < argc {
		i = bytes.IndexByte(rest, 0)
		if i < 0 {
			return "", false, false
		}
		argv = append(argv, string(rest[:i]))
		rest = rest[i+1:]
	}
	return strings.Join(argv, " "), marked(rest, run), len(bytes.Trim(rest, "\x00")) != 0
}

// execing reports whether the arguments of one of this user's processes are missing
// because exec is replacing its program. EIO appears only then. EINVAL can also be
// permanent, so it counts only for a process that has just started.
func execing(k *unix.KinfoProc, err error) bool {
	if int(k.Eproc.Ucred.Uid) != os.Getuid() {
		return false
	}
	return errors.Is(err, unix.EIO) || errors.Is(err, unix.EINVAL) && time.Since(time.Unix(0, k.Proc.P_starttime.Nano())) < 5*time.Second
}

func scanProcess(k *unix.KinfoProc, run string) process {
	p := process{PID: int(k.Proc.P_pid), PPID: int(k.Eproc.Ppid), Start: birth(k), Command: unix.ByteSliceToString(k.Proc.P_comm[:])}
	raw, err := unix.SysctlRaw("kern.procargs2", p.PID)
	cmd, member, ok := darwinArgs(raw, run)
	p.Marked, p.Unreadable, p.execing = member, err != nil || !ok, execing(k, err)
	if cmd != "" {
		p.Command = cmd
	}
	return p
}

func scanProcesses(run string, v *inventory) map[int]process {
	m := map[int]process{}
	rows, err := unix.SysctlKinfoProcSlice("kern.proc.all")
	if err != nil {
		v.Warning = "global process table unavailable; scanning current UID: " + err.Error()
		// Some sandboxes deny the global sysctl but allow proc_listpids and
		// individual kern.proc.pid queries. Limit this fallback to our UID.
		for size := 1024; ; size *= 2 {
			ids := make([]int32, size)
			//lint:ignore SA1019 proc_listpids fallback for CGO-free binaries when kern.proc.all is denied; x/sys exposes no libSystem wrapper.
			//noinspection GoDeprecation
			n, _, errno := unix.Syscall6(unix.SYS_PROC_INFO, 1, 4, uintptr(os.Getuid()), 0, uintptr(unsafe.Pointer(&ids[0])), uintptr(size*4)) //nolint:staticcheck // The CGO-free UID scan fallback has no x/sys libSystem wrapper.
			if errno != 0 {
				v.scanErr = errno
				v.Warning += "; UID scan failed: " + errno.Error()
				return m
			}
			if int(n) >= size*4 {
				continue
			}
			for _, id := range ids[:int(n)/4] {
				k, e := unix.SysctlKinfoProc("kern.proc.pid", int(id))
				if e == nil {
					rows = append(rows, *k)
				} else {
					v.Unreadable++
				}
			}
			break
		}
	}
	for _, k := range rows {
		if k.Proc.P_pid <= 1 || k.Proc.P_stat == 5 {
			continue
		}
		p := scanProcess(&k, run)
		if p.Unreadable {
			v.Unreadable++
		}
		if !p.Marked || sameProcess(p.Start, processStart(p.PID)) {
			m[p.PID] = p
		}
	}
	return m
}
func signalMember(p process, force bool, run string) error {
	if !sameProcess(p.Start, processStart(p.PID)) {
		return os.ErrProcessDone
	}
	raw, err := unix.SysctlRaw("kern.procargs2", p.PID)
	if err != nil {
		return err
	}
	_, match, _ := darwinArgs(raw, run)
	if !match {
		return os.ErrPermission
	}
	if !sameProcess(p.Start, processStart(p.PID)) {
		return os.ErrProcessDone
	}
	return unix.Kill(p.PID, unixSignal(force))
}

// fillCPU reads CPU time with ps, since kinfo_proc does not carry it.
func fillCPU(ps []process) error {
	if len(ps) == 0 {
		return nil
	}
	pids := make([]string, len(ps))
	for i, p := range ps {
		pids[i] = strconv.Itoa(p.PID)
	}
	out, err := exec.Command("/bin/ps", "-o", "pid=,time=", "-p", strings.Join(pids, ",")).Output()
	if err != nil && len(out) == 0 {
		// ps exits 1 when some listed processes are gone; that is not an error here.
		if _, exited := errors.AsType[*exec.ExitError](err); !exited {
			return err
		}
	}
	times := map[int]time.Duration{}
	for line := range strings.Lines(string(out)) {
		f := strings.Fields(line)
		if len(f) != 2 {
			continue
		}
		pid, pidErr := strconv.Atoi(f[0])
		d, timeErr := parsePSTime(f[1])
		if pidErr != nil || timeErr != nil {
			return fmt.Errorf("ps line %q", strings.TrimSpace(line))
		}
		times[pid] = d
	}
	for i := range ps {
		ps[i].cpu = times[ps[i].PID]
	}
	return nil
}

// parsePSTime reads ps cputime: [[DD-]HH:]MM:SS[.ss].
func parsePSTime(s string) (time.Duration, error) {
	var days int
	if d, rest, ok := strings.Cut(s, "-"); ok {
		n, err := strconv.Atoi(d)
		if err != nil {
			return 0, err
		}
		days, s = n, rest
	}
	parts := strings.Split(s, ":")
	if len(parts) < 2 || len(parts) > 3 {
		return 0, fmt.Errorf("cpu time %q", s)
	}
	sec, err := strconv.ParseFloat(parts[len(parts)-1], 64)
	if err != nil {
		return 0, err
	}
	total := time.Duration(sec * float64(time.Second))
	for i, unit := range []time.Duration{time.Minute, time.Hour}[:len(parts)-1] {
		n, err := strconv.Atoi(parts[len(parts)-2-i])
		if err != nil {
			return 0, err
		}
		total += time.Duration(n) * unit
	}
	return total + time.Duration(days)*24*time.Hour, nil
}
