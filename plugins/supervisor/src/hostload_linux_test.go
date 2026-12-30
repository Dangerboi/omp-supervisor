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
}

// The context ends inside the sampling window, which is ten times as long.
func TestMeasureLocalLoadStopsWithItsContext(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), loadWindow/10)
	defer cancel()
	if _, err := measureLocalLoad(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a measurement that was given up returned %v", err)
	}
}

func TestParseProcStat(t *testing.T) {
	busy, total, err := parseProcStat("cpu  10 1 5 100 20 2 3 4 7 7\ncpu0 1 0 0 0\ncpu1 1 0 0 0\nintr 5\n")
	if err != nil || busy != 25 || total != 145 {
		t.Fatalf("busy %d total %d err %v", busy, total, err)
	}
	if _, _, err := parseProcStat("intr 5\n"); err == nil {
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
