package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
)

func measureLocalLoad(ctx context.Context) (hostLoad, error) {
	load := hostLoad{CPUs: runtime.NumCPU()}
	// The two samples of top, one second apart, are the window.
	top, err := loadCommand(ctx, "/usr/bin/top", "-l", "2", "-n", "0", "-s", strconv.Itoa(int(loadWindow.Seconds())))
	if err != nil {
		return load, err
	}
	if load.CPUPercent, err = parseTopCPU(top); err != nil {
		return load, err
	}
	vmStat, err := loadCommand(ctx, "/usr/bin/vm_stat")
	if err != nil {
		return load, err
	}
	if load.MemAvailableMB, err = parseVMStat(vmStat); err != nil {
		return load, err
	}
	size, err := loadCommand(ctx, "/usr/sbin/sysctl", "-n", "hw.memsize")
	if err != nil {
		return load, err
	}
	total, err := strconv.ParseUint(strings.TrimSpace(size), 10, 64)
	if err != nil {
		return load, fmt.Errorf("sysctl hw.memsize: %w", err)
	}
	load.MemTotalMB = int(total >> 20)
	loadavg, err := loadCommand(ctx, "/usr/sbin/sysctl", "-n", "vm.loadavg")
	if err != nil {
		return load, err
	}
	load.Load1, err = parseLoadavg(loadavg)
	return load, err
}

func loadCommand(ctx context.Context, path string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, path, args...)
	cmd.Env = append(os.Environ(), "LC_ALL=C")
	out, err := cmd.Output()
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if err != nil {
		return "", fmt.Errorf("%s: %w", path, err)
	}
	return string(out), nil
}
