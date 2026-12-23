package main

import (
	"os/exec"
	"testing"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

// The command and the processes it starts all opt out of power throttling.
func TestJobProcessesAvoidPowerThrottling(t *testing.T) {
	getProcessInformation := kernel.NewProc("GetProcessInformation")
	if setProcessInformation.Find() != nil || getProcessInformation.Find() != nil {
		t.Skip("this Windows has no process power throttling")
	}
	cmd := exec.Command("cmd.exe", "/d", "/c", "ping.exe -n 60 127.0.0.1 >NUL")
	tree, err := startCommand(cmd, "")
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cleanupErr := tree.cleanup(); cleanupErr != nil {
			t.Error(cleanupErr)
		}
		_ = cmd.Wait()
	}()
	optedOut := func(pid uintptr) bool {
		h, openErr := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(pid))
		if openErr != nil {
			return false
		}
		defer func() { _ = windows.CloseHandle(h) }()
		state := powerThrottlingState{version: 1}
		ok, _, _ := getProcessInformation.Call(uintptr(h), processPowerThrottling, uintptr(unsafe.Pointer(&state)), unsafe.Sizeof(state))
		return ok != 0 && state.controlMask&1 != 0 && state.stateMask&1 == 0
	}
	deadline := time.Now().Add(time.Minute)
	for {
		var list struct {
			assigned, listed uint32
			pids             [16]uintptr
		}
		if err = windows.QueryInformationJobObject(tree.job, windows.JobObjectBasicProcessIdList,
			uintptr(unsafe.Pointer(&list)), uint32(unsafe.Sizeof(list)), nil); err != nil {
			t.Fatal(err)
		}
		done := list.listed >= 2 // cmd.exe and its child
		for _, pid := range list.pids[:list.listed] {
			done = done && optedOut(pid)
		}
		if done {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("job processes are still throttled: %v", list.pids[:list.listed])
		}
		time.Sleep(20 * time.Millisecond)
	}
}
