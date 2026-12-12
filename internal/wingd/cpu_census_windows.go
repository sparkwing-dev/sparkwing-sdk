package wingd

import (
	"maps"
	"strconv"
	"time"
)

func readProcessCensus() (processCensus, bool) {
	raw, ok := windowsProcesses()
	if !ok {
		return processCensus{}, false
	}
	procs := windowsOwnedProcesses(raw, windowsProcessChildren(raw), time.Now())
	rows := make(map[int]processCPUReading, len(procs))
	for pid, p := range procs {
		rows[pid] = processCPUReading{token: strconv.FormatInt(p.startedAt.UnixNano(), 10), startTicks: p.identity.startTicks, parentPID: p.parentPID, birth: p.startedAt, earliestBirth: p.startedAt, cpuSeconds: p.cpuSeconds}
	}
	return processCensus{rows, rows, maps.Clone(rows)}, true
}
