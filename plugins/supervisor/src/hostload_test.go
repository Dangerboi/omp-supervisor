package main

import (
	"testing"
	"time"
)

var loadStart = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// samplesAt records one sample per second offset with the CPU given for it, memory plentiful.
// testLimits are the limits the cases below are written for, whatever the defaults are.
var testLimits = hostLimits{Agents: 32, MinFreeMB: 4096, MaxCPUPercent: 80}

func samplesAt(seconds []int, cpu []float64) loadHistory {
	var h loadHistory
	for i, s := range seconds {
		h = h.add(loadStart.Add(time.Duration(s)*time.Second), hostLoad{MemAvailableMB: 9000, CPUPercent: cpu[i]})
	}
	return h
}

func TestLoadHistoryMemoryThreshold(t *testing.T) {
	for available, want := range map[int]string{
		4095: "4095 MB of memory available, under the minimum of 4096 MB",
		4096: "",
		4097: "",
	} {
		h := loadHistory{}.add(loadStart, hostLoad{MemAvailableMB: available})
		if got := h.full(testLimits, loadStart); got != want {
			t.Errorf("%d MB available: %q, want %q", available, got, want)
		}
	}
}

func TestLoadHistoryCPU(t *testing.T) {
	const reason = "CPU above 80% for the last 30 s"
	for _, tc := range []struct {
		name    string
		seconds []int
		cpu     []float64
		now     int
		want    string
	}{
		{"no history", nil, nil, 0, ""},
		{"one high sample", []int{0}, []float64{99}, 0, ""},
		{"high for 29 s", []int{0, 10, 20, 29}, []float64{90, 90, 90, 90}, 29, ""},
		{"high for 30 s", []int{0, 10, 20, 30}, []float64{90, 90, 90, 90}, 30, reason},
		{"just above the limit", []int{0, 10, 20, 30}, []float64{80.1, 80.1, 80.1, 80.1}, 30, reason},
		{"at the limit", []int{0, 10, 20, 30}, []float64{80, 80, 80, 80}, 30, ""},
		{"one low sample in between", []int{0, 10, 20, 30}, []float64{90, 90, 50, 90}, 30, ""},
		{"low before the last 30 s", []int{0, 10, 20, 30, 40}, []float64{50, 90, 90, 90, 90}, 40, reason},
		{"a stretch not measured", []int{0, 45}, []float64{90, 90}, 45, ""},
		{"nothing measured lately", []int{0, 10, 20, 30}, []float64{90, 90, 90, 90}, 61, ""},
	} {
		got := samplesAt(tc.seconds, tc.cpu).full(testLimits, loadStart.Add(time.Duration(tc.now)*time.Second))
		if got != tc.want {
			t.Errorf("%s: %q, want %q", tc.name, got, tc.want)
		}
	}
}

func TestLoadHistoryDropsSamplesOlderThanTwoMinutes(t *testing.T) {
	now := loadStart
	histories := newLoadHistories(func() time.Time { return now })
	for _, second := range []int{0, 1, 121} {
		now = loadStart.Add(time.Duration(second) * time.Second)
		histories.record("a", hostLoad{MemAvailableMB: second})
	}
	h := histories.of("a")
	if len(h) != 2 || h[0].load.MemAvailableMB != 1 {
		t.Fatalf("kept %+v", h)
	}
	if load, ok := h.latest(loadStart.Add(241 * time.Second)); !ok || load.MemAvailableMB != 121 {
		t.Fatalf("a sample two minutes old was dropped: %+v %v", load, ok)
	}
	if reason := h.full(testLimits, loadStart.Add(242*time.Second)); reason != "" {
		t.Fatalf("a stale sample still makes the host full: %q", reason)
	}
}

func TestParseMacOSLoad(t *testing.T) {
	const vmStat = "Mach Virtual Memory Statistics: (page size of 16384 bytes)\nPages free:                  64.\nPages active:              9999.\nPages inactive:             128.\nPages speculative:           64.\nPages wired down:          9999.\n"
	if mb, err := parseVMStat(vmStat); err != nil || mb != 4 {
		t.Fatalf("vm_stat: %d MB, %v", mb, err)
	}
	if _, err := parseVMStat("Mach Virtual Memory Statistics: (page size of 16384 bytes)\nPages free: 64.\n"); err == nil {
		t.Fatal("a vm_stat without inactive pages was accepted")
	}
	const top = "CPU usage: 1.0% user, 1.0% sys, 98.0% idle \nProcesses: 1\nCPU usage: 50.0% user, 25.0% sys, 25.0% idle \n"
	if pct, err := parseTopCPU(top); err != nil || pct != 75 {
		t.Fatalf("top: %v%%, %v", pct, err)
	}
	if _, err := parseTopCPU("Processes: 1\n"); err == nil {
		t.Fatal("a top output without a CPU line was accepted")
	}
}

func TestCPUPercentStaysInRange(t *testing.T) {
	for _, tc := range []struct {
		busy, total int64
		want        float64
	}{{1, 4, 25}, {-3, 10, 0}, {11, 10, 100}, {0, 0, 0}} {
		if got := cpuPercent(tc.busy, tc.total); got != tc.want {
			t.Errorf("cpuPercent(%d, %d) = %v, want %v", tc.busy, tc.total, got, tc.want)
		}
	}
}
