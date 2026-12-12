//go:build darwin

package wingd

import (
	"context"
	"encoding/binary"
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"

	"github.com/sparkwing-dev/sparkwing/internal/procenv"
)

func (p *procSampler) sample(pid int) (ProcUsage, bool) {
	usages := p.sampleMany([]int{pid}, nil)
	usage, ok := usages[pid]
	return usage, ok
}

// hack: kinfo_proc's own P_pctcpu field is unmaintained on current macOS
// releases -- it reads zero even for a pegged process -- so the CPU
// percentages come from ps while the sysctl supplies only the tree shape.
func (p *procSampler) sampleMany(pids []int, members map[int][]int) map[int]ProcUsage {
	procs, ok := darwinProcesses()
	if !ok {
		p.unmeasuredMetrics(pids)
		return nil
	}
	children := map[int][]int{}
	byPID := map[int]unix.KinfoProc{}
	for _, kp := range procs {
		processID := int(kp.Proc.P_pid)
		byPID[processID] = kp
		children[int(kp.Eproc.Ppid)] = append(children[int(kp.Eproc.Ppid)], processID)
	}

	trees := make(map[int][]int, len(pids))
	seen := map[int]struct{}{}
	allPIDs := make([]int, 0, len(pids))
	for _, pid := range pids {
		if _, ok := byPID[pid]; !ok {
			continue
		}
		var live []int
		for _, member := range members[pid] {
			// safety: ps fails the whole sample when any listed PID is gone.
			if _, ok := byPID[member]; ok {
				live = append(live, member)
			}
		}
		tree := collectSubtree(pid, children, live...)
		trees[pid] = tree
		for _, treePID := range tree {
			if _, ok := seen[treePID]; ok {
				continue
			}
			seen[treePID] = struct{}{}
			allPIDs = append(allPIDs, treePID)
		}
	}
	cpu, memoryByPID, ok := darwinProcessResources(allPIDs)
	if !ok {
		p.unmeasuredMetrics(pids)
		return nil
	}

	usages := make(map[int]ProcUsage, len(trees))
	now := time.Now()
	p.mu.Lock()
	defer p.mu.Unlock()
	for pid, tree := range trees {
		usage := ProcUsage{HasDescendant: len(tree) > 1}
		var sampled bool
		var memory uint64
		memoryMeasured := true
		for _, treePID := range tree {
			resident, measured := memoryByPID[treePID]
			memory += resident
			memoryMeasured = memoryMeasured && measured
			fraction, ok := cpu[treePID]
			if !ok {
				continue
			}
			usage.Fraction += fraction
			sampled = true
		}
		birth := byPID[pid].Proc.P_starttime
		p.recordMetricsLocked(pid, uint64(birth.Sec)*1_000_000+uint64(birth.Usec), usage.Fraction, sampled, memory, memoryMeasured, now)
		if sampled {
			usages[pid] = usage
		}
	}
	return usages
}

func (s *ownedProcSampler) sampleOwned([]OwnedRoot, float64) (map[int]float64, bool) {
	return nil, false
}

func readProcessCensus() (processCensus, bool) {
	before, ok := darwinProcessBirths()
	if !ok {
		return processCensus{}, false
	}
	clock, err := loadDarwinCPUClock()
	if err != nil {
		return processCensus{}, false
	}
	sampledAt := time.Now()
	absoluteNow := clock.now()
	rows := make(map[int]processCPUReading, len(before))
	for pid, row := range before {
		if info, ok := clock.processUsage(pid); ok {
			if info.Start != 0 && info.Start <= absoluteNow {
				row.earliestBirth = datedOrUndatable(sampledAt, time.Duration(float64(absoluteNow-info.Start)*clock.nanosPerTick)+time.Nanosecond)
			}
			row.cpuSeconds = clock.seconds(info.User, info.System)
			row.reapedSeconds = clock.seconds(info.ChildUser, info.ChildSystem)
			rows[pid] = row
		}
	}
	after, ok := darwinProcessBirths()
	if !ok {
		return processCensus{}, false
	}
	return processCensus{before, after, rows}, len(rows) > 0
}

func darwinProcessBirths() (map[int]processCPUReading, bool) {
	procs, ok := darwinProcesses()
	if !ok {
		return nil, false
	}
	births := make(map[int]processCPUReading, len(procs))
	for _, proc := range procs {
		start := proc.Proc.P_starttime
		if start.Sec > 0 {
			births[int(proc.Proc.P_pid)] = processCPUReading{token: fmt.Sprintf("%d:%d", start.Sec, start.Usec), birth: time.Unix(start.Sec, int64(start.Usec)*1000), startTicks: uint64(start.Sec)*1_000_000 + uint64(start.Usec), parentPID: int(proc.Eproc.Ppid), parentUncertain: proc.Eproc.Ppid == 1 || darwinTraced(proc)}
		}
	}
	return births, true
}

func darwinProcesses() ([]unix.KinfoProc, bool) {
	raw, err := unix.SysctlRaw("kern.proc.all")
	if err != nil {
		return nil, false
	}
	size := int(unsafe.Sizeof(unix.KinfoProc{}))
	if size == 0 || len(raw) < size {
		return nil, false
	}
	count := len(raw) / size
	procs := make([]unix.KinfoProc, 0, count)
	for i := 0; i < count; i++ {
		start := i * size
		// #nosec G103 -- decodes a fixed-size kernel struct from a bounds-checked buffer
		procs = append(procs, *(*unix.KinfoProc)(unsafe.Pointer(&raw[start])))
	}
	return procs, true
}

func darwinProcessCPUFractions(pids []int) (map[int]float64, bool) {
	cpu, _, ok := darwinProcessResources(pids)
	return cpu, ok
}

func darwinProcessResources(pids []int) (map[int]float64, map[int]uint64, bool) {
	if len(pids) == 0 {
		return nil, nil, false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	args := []string{"-o", "pid=", "-o", "pcpu=", "-o", "rss=", "-p", darwinPIDList(pids)}
	out, err := procenv.HostCommandContext(ctx, "ps", args...).Output()
	if err != nil {
		return nil, nil, false
	}
	fractions := map[int]float64{}
	memory := map[int]uint64{}
	for _, line := range strings.Split(string(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 3 {
			continue
		}
		pid, err := strconv.Atoi(fields[0])
		if err != nil {
			continue
		}
		percent, err := strconv.ParseFloat(fields[1], 64)
		if err != nil {
			continue
		}
		fractions[pid] = percent / 100.0
		if kib, err := strconv.ParseUint(fields[2], 10, 64); err == nil && kib <= ^uint64(0)/1024 {
			memory[pid] = kib * 1024
		}
	}
	return fractions, memory, len(fractions) > 0
}

func darwinPIDList(pids []int) string {
	parts := make([]string, 0, len(pids))
	for _, pid := range pids {
		parts = append(parts, strconv.Itoa(pid))
	}
	return strings.Join(parts, ",")
}

func sampleHost() (HostStat, error) {
	return sampleDarwinHost(func(ctx context.Context) ([]byte, error) {
		return procenv.HostCommandContext(ctx, "/usr/bin/vm_stat").Output()
	})
}

func sampleDarwinHost(readMemory func(context.Context) ([]byte, error)) (HostStat, error) {
	stat := HostStat{TotalCores: float64(runtime.NumCPU())}

	if mem, err := unix.SysctlUint64("hw.memsize"); err == nil {
		stat.TotalMemoryBytes = mem
	}
	if stat.TotalMemoryBytes == 0 {
		return stat, fmt.Errorf("wingd: hw.memsize unavailable")
	}

	if raw, err := unix.SysctlRaw("vm.loadavg"); err == nil && len(raw) >= 24 {
		ldavg := binary.LittleEndian.Uint32(raw[0:4])
		fscale := binary.LittleEndian.Uint64(raw[16:24])
		if fscale > 0 {
			stat.LoadAverage = float64(ldavg) / float64(fscale)
			stat.LoadMeasured = true
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	output, err := readMemory(ctx)
	if err != nil {
		return stat, fmt.Errorf("wingd: vm_stat: %w", err)
	}
	stat.FreeMemoryBytes, stat.MemoryMeasured = darwinFreeMemory(stat.TotalMemoryBytes, string(output))
	if !stat.MemoryMeasured {
		return stat, fmt.Errorf("wingd: vm_stat returned invalid memory counters")
	}

	return stat, nil
}

func darwinFreeMemory(total uint64, output string) (uint64, bool) {
	lines := strings.Split(strings.TrimSpace(output), "\n")
	pageText, ok := strings.CutPrefix(lines[0], "Mach Virtual Memory Statistics: (page size of ")
	if !ok {
		return 0, false
	}
	pageText, ok = strings.CutSuffix(pageText, " bytes)")
	if !ok {
		return 0, false
	}
	pageSize, err := strconv.ParseUint(pageText, 10, 64)
	if err != nil || pageSize == 0 || pageSize&(pageSize-1) != 0 || total < pageSize {
		return 0, false
	}

	var pages uint64
	seen := make(map[string]bool, 2)
	for _, line := range lines[1:] {
		name, value, found := strings.Cut(line, ":")
		if !found || (name != "Pages free" && name != "Pages inactive") {
			continue
		}
		if seen[name] {
			return 0, false
		}
		seen[name] = true
		value, found = strings.CutSuffix(strings.TrimSpace(value), ".")
		if !found {
			return 0, false
		}
		count, err := strconv.ParseUint(value, 10, 64)
		if err != nil || count > total/pageSize-pages {
			return 0, false
		}
		pages += count
	}
	if len(seen) != 2 {
		return 0, false
	}
	// safety: purgeable pages overlap VM queues; compressor pages are already excluded.
	return pages * pageSize, true
}
