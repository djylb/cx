package main

import (
	"unsafe"

	"golang.org/x/sys/windows"
	"golang.org/x/sys/windows/registry"
)

var (
	getSystemTimes       = kernel.NewProc("GetSystemTimes")
	globalMemoryStatusEx = kernel.NewProc("GlobalMemoryStatusEx")
)

// cpuTimes returns the busy and total time of all CPUs since boot.
func cpuTimes() (busy, total uint64, ok bool) {
	var idle, system, user windows.Filetime
	if r, _, _ := getSystemTimes.Call(uintptr(unsafe.Pointer(&idle)), uintptr(unsafe.Pointer(&system)), uintptr(unsafe.Pointer(&user))); r == 0 {
		return 0, 0, false
	}
	ticks := func(t windows.Filetime) uint64 { return uint64(t.HighDateTime)<<32 | uint64(t.LowDateTime) }
	total = ticks(system) + ticks(user) // System time includes idle time.
	return total - ticks(idle), total, true
}

// memoryStatus is MEMORYSTATUSEX.
type memoryStatus struct {
	length, load                                  uint32
	total, available                              uint64
	totalPage, availablePage                      uint64
	totalVirtual, availableVirtual, availableExtd uint64
}

// windowsFacts asks the system directly: a helper process can take longer to
// start than the probe may last when the host is busy.
func windowsFacts() fields {
	f := fields{}
	status := memoryStatus{length: uint32(unsafe.Sizeof(memoryStatus{}))}
	if r, _, _ := globalMemoryStatusEx.Call(uintptr(unsafe.Pointer(&status))); r != 0 {
		f["memory_total_bytes"], f["memory_available_bytes"] = status.total, status.available
	}
	key, err := registry.OpenKey(registry.LOCAL_MACHINE, `HARDWARE\DESCRIPTION\System\CentralProcessor\0`, registry.QUERY_VALUE)
	if err != nil {
		return f
	}
	if name, _, nameErr := key.GetStringValue("ProcessorNameString"); nameErr == nil {
		f["cpu_model"] = name
	}
	if err = key.Close(); err != nil {
		diagnosticf("cx: close processor registry key: %v\n", err)
	}
	return f
}
