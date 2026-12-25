//go:build windows

package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

// The psmux registry contains its authentication key. Both the registry and
// the launcher must be owned by administrators and inaccessible to job users.
func checkAdministratorPath(path string) error {
	sd, err := windows.GetNamedSecurityInfo(path, windows.SE_FILE_OBJECT, windows.OWNER_SECURITY_INFORMATION|windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		return err
	}
	owner, _, err := sd.Owner()
	if err != nil {
		return err
	}
	administrator := func(sid *windows.SID) bool {
		return sid != nil && (sid.IsWellKnown(windows.WinBuiltinAdministratorsSid) || sid.IsWellKnown(windows.WinLocalSystemSid))
	}
	if !administrator(owner) {
		return errors.New("owner must be Administrators or SYSTEM")
	}
	acl, _, err := sd.DACL()
	if err != nil {
		return err
	}
	if acl == nil || acl.AceCount == 0 {
		return errors.New("expected an administrator-only DACL")
	}
	for i := uint32(0); i < uint32(acl.AceCount); i++ {
		var ace *windows.ACCESS_ALLOWED_ACE
		if err := windows.GetAce(acl, i, &ace); err != nil {
			return err
		}
		if ace.Header.AceType != windows.ACCESS_ALLOWED_ACE_TYPE || !administrator((*windows.SID)(unsafe.Pointer(&ace.SidStart))) {
			return errors.New("expected an administrator-only DACL")
		}
	}
	return nil
}

func commandTokenElevated() (bool, error) {
	var elevated, size uint32
	// IsElevated suppresses query errors. Keep an unavailable measurement
	// distinct from a confirmed unelevated token.
	if err := windows.GetTokenInformation(windows.GetCurrentProcessToken(), windows.TokenElevation, (*byte)(unsafe.Pointer(&elevated)), uint32(unsafe.Sizeof(elevated)), &size); err != nil {
		return false, fmt.Errorf("GetTokenInformation(TokenElevation): %w", err)
	}
	if size != uint32(unsafe.Sizeof(elevated)) {
		return false, fmt.Errorf("GetTokenInformation(TokenElevation) returned %d bytes, expected 4", size)
	}
	return elevated != 0, nil
}

func ownGroup(*exec.Cmd) {}
func killTree(cmd *exec.Cmd) {
	if cmd.Process != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = exec.CommandContext(ctx, "taskkill", "/T", "/F", "/PID", strconv.Itoa(cmd.Process.Pid)).Run()
		_ = cmd.Process.Kill()
	}
}

// Keep the psmux console while detaching the worker from its submitter.
func ignoreHangup() {}
func detachWorker(cmd *exec.Cmd) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.CreationFlags |= syscall.CREATE_NEW_PROCESS_GROUP
}

// withoutConsole lets cmd outlive the psmux window that starts it.
func withoutConsole(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: windows.CREATE_NO_WINDOW}
}
func shellCommand(script string) *exec.Cmd {
	cmd := exec.Command("cmd.exe")
	cmd.SysProcAttr = &syscall.SysProcAttr{CmdLine: `cmd.exe /d /s /c "` + script + `"`}
	return cmd
}

func jobExecutable(path, extensions string) string {
	if extensions == "" {
		extensions = ".COM;.EXE;.BAT;.CMD"
	}
	file := func(candidate string) bool {
		info, err := os.Stat(candidate)
		return err == nil && !info.IsDir()
	}
	if filepath.Ext(path) != "" && file(path) {
		return path
	}
	for ext := range strings.SplitSeq(extensions, ";") {
		if ext == "" || strings.ContainsAny(ext, `:\/`) {
			continue
		}
		if ext[0] != '.' {
			ext = "." + ext
		}
		if candidate := path + ext; file(candidate) {
			return candidate
		}
	}
	return ""
}

var kernel = windows.NewLazySystemDLL("kernel32.dll")
var resumeProcess = windows.NewLazySystemDLL("ntdll.dll").NewProc("NtResumeProcess")

type commandTree struct {
	job, process windows.Handle
	watch        *jobProcessWatch
}

func startCommand(cmd *exec.Cmd, id string) (tree commandTree, err error) {
	// Assign before the first instruction so even immediately spawned children
	// remain reachable after the parent exits.
	var name *uint16
	if id != "" {
		name, err = windows.UTF16PtrFromString(jobObjectName(id))
		if err != nil {
			return commandTree{}, err
		}
	}
	job, err := windows.CreateJobObject(nil, name)
	if err != nil {
		return commandTree{}, err
	}
	var limits windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION
	limits.BasicLimitInformation.LimitFlags = windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE | windows.JOB_OBJECT_LIMIT_PRIORITY_CLASS
	limits.BasicLimitInformation.PriorityClass = windows.BELOW_NORMAL_PRIORITY_CLASS // see jobNice
	if _, err = windows.SetInformationJobObject(job, windows.JobObjectExtendedLimitInformation,
		uintptr(unsafe.Pointer(&limits)), uint32(unsafe.Sizeof(limits))); err != nil {
		_ = windows.CloseHandle(job)
		return commandTree{}, fmt.Errorf("set job limits: %w", err)
	}
	// Without the watcher the job still runs, only slower on hybrid CPUs.
	watch, _ := watchJobProcesses(job)
	defer func() {
		if tree.job == 0 {
			watch.close()
		}
	}()
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.CreationFlags |= windows.CREATE_NEW_PROCESS_GROUP | windows.CREATE_SUSPENDED
	if err = cmd.Start(); err != nil {
		_ = windows.CloseHandle(job)
		return commandTree{}, err
	}
	h, err := windows.OpenProcess(windows.PROCESS_SET_QUOTA|windows.PROCESS_SUSPEND_RESUME|
		windows.PROCESS_TERMINATE|windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(cmd.Process.Pid))
	if err == nil {
		if err = windows.AssignProcessToJobObject(job, h); err == nil {
			if status, _, _ := resumeProcess.Call(uintptr(h)); status != 0 {
				err = fmt.Errorf("NtResumeProcess: %#x", status)
			}
		}
	}
	if err != nil {
		_ = cmd.Process.Kill()
		_ = waitProcess(cmd, 5*time.Second, nil)
		if h != 0 {
			_ = windows.CloseHandle(h)
		}
		_ = windows.CloseHandle(job)
		return commandTree{}, err
	}
	return commandTree{job, h, watch}, nil
}

type jobAccounting struct {
	_               [4]int64
	_               [2]uint32
	activeProcesses uint32
	_               uint32
}

func stopJob(job windows.Handle) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var info jobAccounting
	for sent := false; ; sent = true {
		if err := windows.QueryInformationJobObject(job, windows.JobObjectBasicAccountingInformation,
			uintptr(unsafe.Pointer(&info)), uint32(unsafe.Sizeof(info)), nil); err != nil {
			return fmt.Errorf("query job processes: %w", err)
		}
		if info.activeProcesses == 0 {
			return nil
		}
		if !sent {
			if err := windows.TerminateJobObject(job, 1); err != nil {
				return fmt.Errorf("terminate job: %w", err)
			}
		}
		if err := pause(ctx, 20*time.Millisecond); err != nil {
			return fmt.Errorf("%d processes still in Job Object: %w", info.activeProcesses, err)
		}
	}
}

func (t *commandTree) cleanup() error {
	if t.job == 0 {
		return nil
	}
	// An inventory reader can hold a query handle after the runner closes
	// its handle. Explicit termination also makes normal teardown synchronous.
	err := stopJob(t.job)
	_ = windows.CloseHandle(t.job)
	_ = windows.CloseHandle(t.process)
	t.watch.close()
	*t = commandTree{}
	return err
}
func commandExitCode(state *os.ProcessState) int64 { return int64(uint32(state.ExitCode())) }
