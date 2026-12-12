//go:build linux

package wingd

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

const linuxClockTicks = 100.0

func (p *procSampler) sample(pid int) (ProcUsage, bool) {
	usages := p.sampleMany([]int{pid}, nil)
	usage, ok := usages[pid]
	return usage, ok
}

func (p *procSampler) sampleMany(pids []int, members map[int][]int) map[int]ProcUsage {
	procs, _, ok := linuxProcesses()
	if !ok {
		p.unmeasuredMetrics(pids)
		return nil
	}
	now := time.Now()

	children := map[int][]int{}
	for processID, proc := range procs {
		children[proc.parentPID] = append(children[proc.parentPID], processID)
	}

	trees := make(map[int][]int, len(pids))
	for _, pid := range pids {
		if _, ok := procs[pid]; !ok {
			p.forget(pid)
			continue
		}
		trees[pid] = collectSubtree(pid, children, members[pid]...)
	}

	usages := make(map[int]ProcUsage, len(trees))
	p.mu.Lock()
	defer p.mu.Unlock()
	previous := make(map[int]cpuSample, len(p.last))
	for pid, sample := range p.last {
		previous[pid] = sample
	}
	nextSamples := map[int]cpuSample{}
	for pid, tree := range trees {
		usage := ProcUsage{HasDescendant: len(tree) > 1}
		var sampled bool
		var memory uint64
		memoryMeasured := true
		p.pruneTreeLocked(pid, trackedPIDs(tree))
		for _, treePID := range tree {
			proc, ok := procs[treePID]
			if !ok {
				continue
			}
			memory += proc.memoryBytes
			memoryMeasured = memoryMeasured && proc.memoryMeasured
			current := cpuSample{
				cpuSeconds: proc.cpuSeconds,
				at:         now,
				startTicks: proc.startTicks,
			}
			nextSamples[treePID] = current
			prev, ok := previous[treePID]
			if !ok {
				continue
			}
			frac, ok := processCPUFraction(prev, current)
			if !ok {
				continue
			}
			if frac > 0 {
				usage.Fraction += frac
			}
			sampled = true
		}
		p.recordMetricsLocked(pid, procs[pid].startTicks, usage.Fraction, sampled, memory, memoryMeasured, now)
		if sampled {
			usages[pid] = usage
		}
	}
	for pid, sample := range nextSamples {
		p.last[pid] = sample
	}
	return usages
}

func (s *ownedProcSampler) sampleOwned(roots []OwnedRoot, arbitratedCores float64) (map[int]float64, bool) {
	return s.sampleOwnedFrom(time.Now, roots, arbitratedCores)
}

// safety: the clock must carry a monotonic reading; a wall-only one refuses every
// root and charges the whole machine.
func (s *ownedProcSampler) sampleOwnedFrom(
	clock func() time.Time,
	roots []OwnedRoot,
	arbitratedCores float64,
) (map[int]float64, bool) {
	scanStart := clock()
	procs, _, ok := linuxProcesses()
	if !ok {
		return nil, false
	}
	now := clock()
	processes := linuxOwnedProcesses(procs, now, linuxUptime())
	return s.creditScan(processes, roots, scanWindow{startedListingAt: scanStart, readAt: now}, arbitratedCores), true
}

// safety: the tree total a parent carries already holds every child it reaped, so
// crediting it here counts one reaped child under every ancestor it had.
func linuxOwnedProcesses(procs map[int]linuxProc, now time.Time, uptimeSeconds float64) map[int]ownedProcess {
	processes := make(map[int]ownedProcess, len(procs))
	for processID, proc := range procs {
		processes[processID] = ownedProcess{
			parentPID:  proc.parentPID,
			identity:   processIdentity{pid: processID, startTicks: proc.startTicks},
			cpuSeconds: proc.selfCPUSeconds,
			startedAt:  linuxProcessStart(now, uptimeSeconds, proc.startTicks),
		}
	}
	return processes
}

func linuxMayAdopt(pid int) bool {
	return pid <= 1 || !linuxNormalNamespacePID(readWholeFile(fmt.Sprintf("/proc/%d/status", pid)), pid)
}

func linuxNormalNamespacePID(status string, pid int) bool {
	for line := range strings.SplitSeq(status, "\n") {
		if value, ok := strings.CutPrefix(line, "NSpid:"); ok {
			ids := strings.Fields(value)
			if len(ids) == 0 || ids[0] != strconv.Itoa(pid) {
				return false
			}
			for _, id := range ids {
				n, err := strconv.Atoi(id)
				if err != nil || n <= 1 {
					return false
				}
			}
			return true
		}
	}
	return false
}

type linuxProc struct {
	cpuSeconds     float64
	mayAdopt       bool
	exited         bool
	memoryBytes    uint64
	memoryMeasured bool
	parentPID      int
	startTicks     uint64
	selfCPUSeconds float64
	reapedSeconds  float64
}

func linuxProcesses() (map[int]linuxProc, bool, bool) {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil, false, false
	}
	complete := true
	procs := map[int]linuxProc{}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		pid, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}
		proc, err := readLinuxProcess(pid)
		if err == nil {
			procs[pid] = proc
		} else if !errors.Is(err, os.ErrNotExist) && !errors.Is(err, unix.ESRCH) {
			complete = false
		}
	}
	return procs, complete, true
}

func linuxProcess(pid int) (linuxProc, bool) {
	proc, err := readLinuxProcess(pid)
	return proc, err == nil
}

func readLinuxProcess(pid int) (linuxProc, error) {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return linuxProc{}, err
	}
	proc, ok := parseLinuxProcessStat(string(data))
	if !ok {
		return linuxProc{}, fmt.Errorf("invalid stat for PID %d", pid)
	}
	return proc, nil
}

func linuxProcMountVisible(mounts string) bool {
	var found bool
	for line := range strings.SplitSeq(mounts, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 4 || fields[1] != "/proc" || fields[2] != "proc" {
			continue
		}
		found = true
		for option := range strings.SplitSeq(fields[3], ",") {
			if mode, ok := strings.CutPrefix(option, "hidepid="); ok && mode != "0" && mode != "off" {
				return false
			}
		}
	}
	return found
}

func parseLinuxProcessStat(line string) (linuxProc, bool) {
	rparen := strings.LastIndexByte(line, ')')
	if rparen < 0 || rparen+2 >= len(line) {
		return linuxProc{}, false
	}
	fields := strings.Fields(line[rparen+2:])
	if len(fields) < 20 {
		return linuxProc{}, false
	}
	parent, err := strconv.Atoi(fields[1])
	if err != nil {
		return linuxProc{}, false
	}
	utime, err1 := strconv.ParseFloat(fields[11], 64)
	stime, err2 := strconv.ParseFloat(fields[12], 64)
	cutime, err3 := strconv.ParseFloat(fields[13], 64)
	cstime, err4 := strconv.ParseFloat(fields[14], 64)
	startTicks, err5 := strconv.ParseUint(fields[19], 10, 64)
	if err1 != nil || err2 != nil || err3 != nil || err4 != nil || err5 != nil {
		return linuxProc{}, false
	}
	var memory uint64
	memoryMeasured := false
	if len(fields) >= 22 {
		pages, err := strconv.ParseUint(fields[21], 10, 64)
		if err == nil && pages <= ^uint64(0)/uint64(os.Getpagesize()) {
			memory, memoryMeasured = pages*uint64(os.Getpagesize()), true
		}
	}
	return linuxProc{
		exited:      fields[0] == "Z",
		memoryBytes: memory, memoryMeasured: memoryMeasured,
		parentPID:      parent,
		startTicks:     startTicks,
		cpuSeconds:     (utime + stime + cutime + cstime) / linuxClockTicks,
		selfCPUSeconds: (utime + stime) / linuxClockTicks,
		reapedSeconds:  (cutime + cstime) / linuxClockTicks,
	}, true
}

func sampleHost() (HostStat, error) {
	stat := HostStat{TotalCores: float64(runtime.NumCPU())}

	var si unix.Sysinfo_t
	if err := unix.Sysinfo(&si); err != nil {
		return stat, err
	}
	unit := uint64(si.Unit)
	if unit == 0 {
		unit = 1
	}
	stat.TotalMemoryBytes = uint64(si.Totalram) * unit
	stat.FreeMemoryBytes = uint64(si.Freeram) * unit
	stat.LoadAverage = float64(si.Loads[0]) / 65536.0
	stat.LoadMeasured = true
	stat.MemoryMeasured = true

	if avail, ok := readMemAvailable(); ok {
		stat.FreeMemoryBytes = avail
	}
	return stat, nil
}

func readMemAvailable() (uint64, bool) {
	data, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return 0, false
	}
	sc := bufio.NewScanner(bytes.NewReader(data))
	for sc.Scan() {
		line := sc.Text()
		if !bytes.HasPrefix([]byte(line), []byte("MemAvailable:")) {
			continue
		}
		fields := bytes.Fields([]byte(line))
		if len(fields) < 2 {
			return 0, false
		}
		kb, err := strconv.ParseUint(string(fields[1]), 10, 64)
		if err != nil {
			return 0, false
		}
		return kb * 1024, true
	}
	return 0, false
}

func linuxProcessStart(now time.Time, uptimeSeconds float64, startTicks uint64) time.Time {
	return processStartFromUptime(now, uptimeSeconds, float64(startTicks)/linuxClockTicks)
}

func linuxUptime() float64 {
	data, err := os.ReadFile("/proc/uptime")
	if err != nil {
		return 0
	}
	seconds, ok := parseProcUptime(string(data))
	if !ok {
		return 0
	}
	return seconds
}

func inspectCommandCPU(pid int, token string, phase commandPhase) (commandCPUReading, error) {
	terminal := phase == commandFinished

	familyUncertain := false
	if phase == commandEnrolled {
		processes, complete, ok := linuxProcesses()
		familyUncertain = !ok || !complete || !linuxProcMountVisible(readWholeFile("/proc/self/mounts"))
		for _, row := range processes {
			if row.parentPID == pid {
				familyUncertain = true
				break
			}
		}
	}
	proc, ok := linuxProcess(pid)
	if !ok || terminal && !proc.exited || strconv.FormatUint(proc.startTicks, 10) != token {
		return commandCPUReading{}, fmt.Errorf("command CPU unavailable for PID %d", pid)
	}
	if !terminal {
		return commandCPUReading{PID: pid, StartTicks: proc.startTicks, Birth: linuxProcessStart(time.Now(), linuxUptime(), proc.startTicks), Seconds: proc.selfCPUSeconds, reapedSeconds: proc.reapedSeconds, familyUncertain: familyUncertain}, nil
	}
	mayAdopt := proc.reapedSeconds > 0 && linuxMayAdopt(pid)
	parents := linuxParentChain(pid, proc)
	now := time.Now()
	return commandCPUReading{
		familyUncertain: mayAdopt || proc.reapedSeconds > 0 && len(parents) == 0,
		PID:             pid, Birth: linuxProcessStart(now, linuxUptime(), proc.startTicks), Finished: now,
		Seconds: proc.selfCPUSeconds, StartTicks: proc.startTicks,
		reapedSeconds: proc.reapedSeconds, parentChain: parents,
	}, nil
}

func linuxParentChain(pid int, proc linuxProc) []processIdentity {
	var chain []processIdentity
	seen := make(map[processIdentity]bool)
	for proc.parentPID > 0 {
		parentPID := proc.parentPID
		parent, ok := linuxProcess(parentPID)
		if !ok || parent.startTicks > proc.startTicks {
			break
		}
		current, ok := linuxProcess(pid)
		if !ok || current.startTicks != proc.startTicks || current.parentPID != parentPID {
			break
		}
		id := processIdentity{parentPID, parent.startTicks}
		if seen[id] {
			break
		}
		seen[id] = true
		chain = append(chain, id)
		pid, proc = parentPID, parent
	}
	return chain
}
