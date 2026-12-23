package main

import (
	"unsafe"

	"golang.org/x/sys/windows"
)

// Windows throttles processes without a visible window to the efficiency cores
// of a hybrid CPU, whatever their priority class. Measured on a CPU with 16
// performance threads and 8 efficiency cores, 16 busy processes used only the
// efficiency cores; opting out made them four times as fast. A child does not
// inherit the setting, so the job object reports each new process.
var setProcessInformation = kernel.NewProc("SetProcessInformation")
var getQueuedCompletionStatus = kernel.NewProc("GetQueuedCompletionStatus")

const processPowerThrottling = 4 // ProcessPowerThrottling

type powerThrottlingState struct{ version, controlMask, stateMask uint32 }

func disablePowerThrottling(pid uint32) error {
	h, err := windows.OpenProcess(windows.PROCESS_SET_INFORMATION, false, pid)
	if err != nil {
		return err
	}
	defer func() { _ = windows.CloseHandle(h) }()
	// Take control of the execution speed policy and leave it off.
	state := powerThrottlingState{version: 1, controlMask: 1}
	if ok, _, callErr := setProcessInformation.Call(uintptr(h), processPowerThrottling,
		uintptr(unsafe.Pointer(&state)), unsafe.Sizeof(state)); ok == 0 {
		return callErr
	}
	return nil
}

type jobCompletionPort struct {
	key  uintptr
	port windows.Handle
}

type jobProcessWatch struct {
	port windows.Handle
	done chan struct{}
}

const (
	jobNewProcess = 6          // JOB_OBJECT_MSG_NEW_PROCESS
	jobWatchStop  = ^uint32(0) // not a job message
)

func watchJobProcesses(job windows.Handle) (*jobProcessWatch, error) {
	if err := setProcessInformation.Find(); err != nil {
		return nil, err // Windows 7
	}
	port, err := windows.CreateIoCompletionPort(windows.InvalidHandle, 0, 0, 1)
	if err != nil {
		return nil, err
	}
	link := jobCompletionPort{port: port}
	if _, err = windows.SetInformationJobObject(job, windows.JobObjectAssociateCompletionPortInformation,
		uintptr(unsafe.Pointer(&link)), uint32(unsafe.Sizeof(link))); err != nil {
		_ = windows.CloseHandle(port)
		return nil, err
	}
	w := &jobProcessWatch{port: port, done: make(chan struct{})}
	go func() {
		defer close(w.done)
		for {
			var message uint32
			var key, pid uintptr // the overlapped value carries the process ID
			if ok, _, _ := getQueuedCompletionStatus.Call(uintptr(port), uintptr(unsafe.Pointer(&message)),
				uintptr(unsafe.Pointer(&key)), uintptr(unsafe.Pointer(&pid)), windows.INFINITE); ok == 0 || message == jobWatchStop {
				return
			}
			if message == jobNewProcess {
				// The process may have ended, or belong to another account.
				_ = disablePowerThrottling(uint32(pid))
			}
		}
	}()
	return w, nil
}

func (w *jobProcessWatch) close() {
	if w == nil {
		return
	}
	if err := windows.PostQueuedCompletionStatus(w.port, jobWatchStop, 0, nil); err != nil {
		return // leaves the port to process exit rather than closing it in use
	}
	<-w.done
	_ = windows.CloseHandle(w.port)
}
