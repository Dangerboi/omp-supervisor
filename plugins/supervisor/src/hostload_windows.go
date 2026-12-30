package main

import (
	"context"
	"fmt"
	"runtime"
	"syscall"
	"unsafe"
)

var (
	kernel32Load         = syscall.NewLazyDLL("kernel32.dll")
	globalMemoryStatusEx = kernel32Load.NewProc("GlobalMemoryStatusEx")
	getSystemTimes       = kernel32Load.NewProc("GetSystemTimes")
)

type memoryStatusEx struct {
	length, memoryLoad                 uint32
	totalPhys, availPhys               uint64
	totalPageFile, availPageFile       uint64
	totalVirtual, availVirtual, availX uint64
}

// measureLocalLoad leaves Load1 at 0: Windows has no load average.
func measureLocalLoad(ctx context.Context) (hostLoad, error) {
	load := hostLoad{CPUs: runtime.NumCPU()}
	if err := ctx.Err(); err != nil {
		return load, err
	}
	busy, total, err := systemTimes()
	if err != nil {
		return load, err
	}
	if err := waitLoadWindow(ctx); err != nil {
		return load, err
	}
	busy2, total2, err := systemTimes()
	if err != nil {
		return load, err
	}
	load.CPUPercent = cpuPercent(int64(busy2-busy), int64(total2-total))
	status := memoryStatusEx{}
	status.length = uint32(unsafe.Sizeof(status))
	if ok, _, err := globalMemoryStatusEx.Call(uintptr(unsafe.Pointer(&status))); ok == 0 {
		return load, fmt.Errorf("GlobalMemoryStatusEx: %w", err)
	}
	load.MemAvailableMB, load.MemTotalMB = int(status.availPhys>>20), int(status.totalPhys>>20)
	return load, nil
}

// systemTimes sums all processors. The kernel time of GetSystemTimes includes the idle time.
func systemTimes() (busy, total uint64, err error) {
	var idle, kernel, user syscall.Filetime
	ok, _, callErr := getSystemTimes.Call(uintptr(unsafe.Pointer(&idle)), uintptr(unsafe.Pointer(&kernel)), uintptr(unsafe.Pointer(&user)))
	if ok == 0 {
		return 0, 0, fmt.Errorf("GetSystemTimes: %w", callErr)
	}
	ticks := func(t syscall.Filetime) uint64 { return uint64(t.HighDateTime)<<32 | uint64(t.LowDateTime) }
	total = ticks(kernel) + ticks(user)
	return total - ticks(idle), total, nil
}
