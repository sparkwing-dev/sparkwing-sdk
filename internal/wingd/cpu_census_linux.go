package wingd

import (
	"strconv"
	"time"
)

func readProcessCensus() (processCensus, bool) {
	raw, complete, ok := linuxProcesses()
	if !ok {
		return processCensus{}, false
	}
	now, uptime := time.Now(), linuxUptime()
	before := make(map[int]processCPUReading, len(raw))
	parents := make(map[int]bool)
	for _, p := range raw {
		parents[p.parentPID] = true
	}
	for pid, p := range raw {
		if parents[pid] || p.reapedSeconds > 0 {
			p.mayAdopt = linuxMayAdopt(pid)
			raw[pid] = p
		}
	}
	afterRaw, full, ok := linuxProcesses()
	if !ok {
		return processCensus{}, false
	}
	complete = complete && full && linuxProcMountVisible(readWholeFile("/proc/self/mounts"))
	rows := make(map[int]processCPUReading, len(raw))
	after := make(map[int]processCPUReading, len(afterRaw))
	for pid, p := range raw {
		birth := linuxProcessStart(now, uptime, p.startTicks)
		r := processCPUReading{token: strconv.FormatUint(p.startTicks, 10), birth: birth, earliestBirth: birth, startTicks: p.startTicks, parentPID: p.parentPID, parentUncertain: raw[p.parentPID].mayAdopt, reapsUncertain: p.mayAdopt || !complete || p.reapedSeconds != afterRaw[pid].reapedSeconds, cpuSeconds: p.selfCPUSeconds, reapedSeconds: p.reapedSeconds}
		before[pid], rows[pid] = r, r
	}
	for pid, p := range afterRaw {
		after[pid] = processCPUReading{startTicks: p.startTicks, parentPID: p.parentPID}
	}
	return processCensus{before, after, rows}, true
}
