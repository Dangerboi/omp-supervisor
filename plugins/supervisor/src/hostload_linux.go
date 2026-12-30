package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
)

func measureLocalLoad(ctx context.Context) (hostLoad, error) {
	var load hostLoad
	if err := ctx.Err(); err != nil {
		return load, err
	}
	busy, total, _, err := readProcStat()
	if err != nil {
		return load, err
	}
	if err := waitLoadWindow(ctx); err != nil {
		return load, err
	}
	busy2, total2, cpus, err := readProcStat()
	if err != nil {
		return load, err
	}
	load.CPUs, load.CPUPercent = cpus, cpuPercent(int64(busy2-busy), int64(total2-total))
	meminfo, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return load, err
	}
	if load.MemAvailableMB, load.MemTotalMB, err = parseMeminfo(string(meminfo)); err != nil {
		return load, err
	}
	loadavg, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		return load, err
	}
	load.Load1, err = parseLoadavg(string(loadavg))
	return load, err
}

func readProcStat() (busy, total uint64, cpus int, err error) {
	data, err := os.ReadFile("/proc/stat")
	if err != nil {
		return 0, 0, 0, err
	}
	return parseProcStat(string(data))
}

// parseProcStat counts the time waiting for I/O as idle, and leaves out the guest columns, which
// user and nice already hold.
func parseProcStat(data string) (busy, total uint64, cpus int, err error) {
	for _, line := range strings.Split(data, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 || !strings.HasPrefix(fields[0], "cpu") {
			continue
		}
		if fields[0] != "cpu" {
			cpus++
			continue
		}
		for i, field := range fields[1:min(len(fields), 9)] {
			n, err := strconv.ParseUint(field, 10, 64)
			if err != nil {
				return 0, 0, 0, fmt.Errorf("/proc/stat: %q is not a tick count", field)
			}
			total += n
			if i != 3 && i != 4 {
				busy += n
			}
		}
	}
	if total == 0 || cpus == 0 {
		return 0, 0, 0, errors.New("/proc/stat: no CPU times")
	}
	return busy, total, cpus, nil
}

func parseMeminfo(data string) (available, total int, err error) {
	found := 0
	for _, line := range strings.Split(data, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 || fields[0] != "MemTotal:" && fields[0] != "MemAvailable:" {
			continue
		}
		kb, err := strconv.Atoi(fields[1])
		if err != nil {
			return 0, 0, fmt.Errorf("/proc/meminfo: %q is not a size", fields[1])
		}
		if fields[0] == "MemTotal:" {
			total = kb >> 10
		} else {
			available = kb >> 10
		}
		found++
	}
	if found != 2 {
		return 0, 0, errors.New("/proc/meminfo: MemTotal or MemAvailable is missing")
	}
	return available, total, nil
}
