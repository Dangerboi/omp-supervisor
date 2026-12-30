package main

import (
	"context"
	"errors"
	"syscall"
	"testing"
)

func TestMeasureLocalLoadOnThisHost(t *testing.T) {
	load, err := measureLocalLoad(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if load.MemTotalMB < 256 || load.MemTotalMB > 64<<20 || load.MemAvailableMB <= 0 || load.MemAvailableMB > load.MemTotalMB {
		t.Fatalf("memory: %+v", load)
	}
	var info syscall.Sysinfo_t
	if err := syscall.Sysinfo(&info); err != nil {
		t.Fatal(err)
	}
	if want := int(uint64(info.Totalram) * uint64(info.Unit) >> 20); load.MemTotalMB < want-1 || load.MemTotalMB > want+1 {
		t.Fatalf("total memory %d MB, the kernel says %d MB", load.MemTotalMB, want)
	}
	if load.CPUs < 1 || load.CPUs > 4096 || load.CPUPercent < 0 || load.CPUPercent > 100 || load.Load1 < 0 {
		t.Fatalf("cpu: %+v", load)
	}
}

func TestMeasureLocalLoadStopsWithItsContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := measureLocalLoad(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("a cancelled measurement returned %v", err)
	}
}

func TestParseProcStat(t *testing.T) {
	busy, total, cpus, err := parseProcStat("cpu  10 1 5 100 20 2 3 4 7 7\ncpu0 1 0 0 0\ncpu1 1 0 0 0\nintr 5\n")
	if err != nil || busy != 25 || total != 145 || cpus != 2 {
		t.Fatalf("busy %d total %d cpus %d err %v", busy, total, cpus, err)
	}
	if _, _, _, err := parseProcStat("intr 5\n"); err == nil {
		t.Fatal("a stat without CPU lines was accepted")
	}
}

func TestParseMeminfo(t *testing.T) {
	available, total, err := parseMeminfo("MemTotal:  8388608 kB\nMemFree: 1024 kB\nMemAvailable:    2097152 kB\n")
	if err != nil || available != 2048 || total != 8192 {
		t.Fatalf("available %d total %d err %v", available, total, err)
	}
	if _, _, err := parseMeminfo("MemTotal: 8388608 kB\nMemFree: 1024 kB\n"); err == nil {
		t.Fatal("a meminfo without MemAvailable was accepted")
	}
}
