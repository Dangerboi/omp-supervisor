package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// hostLoad is one measurement of a host, in the shape the launcher answers host_load with.
type hostLoad struct {
	MemAvailableMB int     `json:"mem_available_mb"`
	MemTotalMB     int     `json:"mem_total_mb"`
	CPUs           int     `json:"cpus"`
	CPUPercent     float64 `json:"cpu_percent"`
	Load1          float64 `json:"load1"`
}

const (
	loadWindow = time.Second
	cpuWindow  = 30 * time.Second
	sampleKeep = 2 * time.Minute
)

func waitLoadWindow(ctx context.Context) error {
	timer := time.NewTimer(loadWindow)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// cpuPercent takes signed counter differences: a counter may step back between two readings.
func cpuPercent(busy, total int64) float64 {
	if total <= 0 {
		return 0
	}
	return min(max(float64(busy)/float64(total)*100, 0), 100)
}

// parseVMStat returns the memory macOS can hand out without swapping, in MB.
func parseVMStat(out string) (int, error) {
	_, rest, ok := strings.Cut(out, "page size of ")
	size, _, _ := strings.Cut(rest, " ")
	pageSize, err := strconv.ParseUint(size, 10, 64)
	if !ok || err != nil {
		return 0, errors.New("vm_stat: no page size")
	}
	var pages uint64
	found := 0
	for _, line := range strings.Split(out, "\n") {
		name, value, _ := strings.Cut(line, ":")
		switch name {
		case "Pages free", "Pages inactive", "Pages speculative":
			n, err := strconv.ParseUint(strings.TrimSuffix(strings.TrimSpace(value), "."), 10, 64)
			if err != nil {
				return 0, fmt.Errorf("vm_stat: %q is not a page count", strings.TrimSpace(line))
			}
			pages += n
			found++
		}
	}
	if found != 3 {
		return 0, errors.New("vm_stat: the free, inactive and speculative page counts are not all there")
	}
	return int(pages * pageSize >> 20), nil
}

// parseTopCPU reads the last "CPU usage" line: the first sample of top covers the time since boot.
func parseTopCPU(out string) (float64, error) {
	at := strings.LastIndex(out, "CPU usage:")
	if at < 0 {
		return 0, errors.New("top: no CPU usage line")
	}
	line, _, _ := strings.Cut(out[at:], "\n")
	before, ok := strings.CutSuffix(strings.TrimSpace(line), "% idle")
	idle, err := strconv.ParseFloat(before[strings.LastIndexByte(before, ' ')+1:], 64)
	if !ok || err != nil {
		return 0, fmt.Errorf("top: no idle share in %q", line)
	}
	return cpuPercent(int64((100-idle)*100), 100*100), nil
}

// parseLoadavg reads the first number of /proc/loadavg or of sysctl's "{ 1.0 2.0 3.0 }".
func parseLoadavg(out string) (float64, error) {
	for _, field := range strings.Fields(out) {
		if field != "{" {
			return strconv.ParseFloat(field, 64)
		}
	}
	return 0, errors.New("no load average")
}

type loadSample struct {
	at   time.Time
	load hostLoad
}

// loadHistory is the samples of one host, oldest first. It only drops from the front and appends,
// so a copy of the slice stays valid while the host goes on being sampled.
type loadHistory []loadSample

func (h loadHistory) add(at time.Time, load hostLoad) loadHistory {
	old := slices.IndexFunc(h, func(s loadSample) bool { return at.Sub(s.at) <= sampleKeep })
	if old < 0 {
		old = len(h)
	}
	return append(h[old:], loadSample{at, load})
}

func (h loadHistory) latest(now time.Time) (hostLoad, bool) {
	if len(h) == 0 || now.Sub(h[len(h)-1].at) > sampleKeep {
		return hostLoad{}, false
	}
	return h[len(h)-1].load, true
}

// hostLoadFresh is how old a measurement may be and still stand for the machine now.
const hostLoadFresh = 20 * time.Second

func (h loadHistory) fresh(now time.Time) bool {
	return len(h) > 0 && now.Sub(h[len(h)-1].at) < hostLoadFresh
}

// full says why the host's load leaves no room, or "". CPU counts only when it was above the limit
// for all of the last cpuWindow, with no stretch of that time left unmeasured.
func (h loadHistory) full(limits hostLimits, now time.Time) string {
	load, ok := h.latest(now)
	if !ok {
		return ""
	}
	if load.MemAvailableMB < limits.MinFreeMB {
		return fmt.Sprintf("%d MB of memory available, under the minimum of %d MB", load.MemAvailableMB, limits.MinFreeMB)
	}
	later := now
	for i := len(h) - 1; i >= 0; i-- {
		s := h[i]
		if s.load.CPUPercent <= limits.MaxCPUPercent || later.Sub(s.at) > cpuWindow {
			break
		}
		if now.Sub(s.at) >= cpuWindow {
			return fmt.Sprintf("CPU above %g%% for the last %d s", limits.MaxCPUPercent, int(cpuWindow/time.Second))
		}
		later = s.at
	}
	return ""
}

// loadHistories holds the history of every sampled host.
type loadHistories struct {
	mu    sync.Mutex
	now   func() time.Time
	hosts map[string]loadHistory
}

func newLoadHistories(now func() time.Time) *loadHistories {
	return &loadHistories{now: now, hosts: map[string]loadHistory{}}
}

func (h *loadHistories) record(host string, load hostLoad) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.hosts[host] = h.hosts[host].add(h.now(), load)
}

func (h *loadHistories) of(host string) loadHistory {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.hosts[host]
}
