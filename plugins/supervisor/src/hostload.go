package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// The launcher answers host_load in this shape.
type hostLoad struct {
	MemAvailableMB int     `json:"mem_available_mb"`
	MemTotalMB     int     `json:"mem_total_mb"`
	CPUPercent     float64 `json:"cpu_percent"`
	hostDisk
}

// hostDisk is the drive with the least free space among those a checkout fills. A launcher from before it was
// reported leaves it out, and so does a host that cannot say.
type hostDisk struct {
	DiskFreeMB *int   `json:"disk_free_mb,omitempty"`
	Disk       string `json:"disk,omitempty"`
	// Hangs are the drives that gave no answer.
	Hangs []string `json:"disk_hangs,omitempty"`
}

const hungDiskRest = 10 * time.Minute

// hungDisks are the drives a host is not asked about for now: each question to one leaves a process behind there.
var hungDisks = hungDiskList{until: map[string]map[string]time.Time{}}

type hungDiskList struct {
	mu    sync.Mutex
	until map[string]map[string]time.Time
}

// diskHost names a host by all that leads to it, so that two aliases of one host share what is known of its drives.
func diskHost(target *remoteMachine) string {
	return strings.Join(slices.Concat([]string{target.SSHHost, target.Command, target.ProxyCommand, target.FactoryComputer}, target.SSHOptions), "\x00")
}

func (h *hungDiskList) note(host string, disks []string, now time.Time) {
	if len(disks) == 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.until[host] == nil {
		h.until[host] = map[string]time.Time{}
	}
	for _, disk := range disks {
		h.until[host][disk] = now.Add(hungDiskRest)
	}
}

func (h *hungDiskList) of(host string, now time.Time) []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	maps.DeleteFunc(h.until[host], func(_ string, until time.Time) bool { return !now.Before(until) })
	return slices.Sorted(maps.Keys(h.until[host]))
}

func (d hostDisk) tooFull(limits hostLimits) string {
	if d.DiskFreeMB == nil || *d.DiskFreeMB >= limits.MinFreeDiskMB {
		return ""
	}
	return fmt.Sprintf("%d MB free on the drive of %s, under the minimum of %d MB", *d.DiskFreeMB, hostText(d.Disk), limits.MinFreeDiskMB)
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

const hostLoadFresh = 20 * time.Second

func (h loadHistory) fresh(now time.Time) bool {
	return len(h) > 0 && now.Sub(h[len(h)-1].at) < hostLoadFresh
}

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
