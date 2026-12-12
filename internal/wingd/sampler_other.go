//go:build !darwin && !linux && !windows

package wingd

import (
	"errors"
	"runtime"
)

func sampleHost() (HostStat, error) {
	return HostStat{TotalCores: float64(runtime.NumCPU())}, nil
}

func (p *procSampler) sample(int) (ProcUsage, bool) { return ProcUsage{}, false }

func (p *procSampler) sampleMany([]int, map[int][]int) map[int]ProcUsage { return nil }

func (s *ownedProcSampler) sampleOwned([]OwnedRoot, float64) (map[int]float64, bool) {
	return nil, false
}
func inspectCommandCPU(int, string, commandPhase) (commandCPUReading, error) {
	return commandCPUReading{}, errors.New("command command CPU unavailable")
}

func readProcessCensus() (processCensus, bool) { return processCensus{}, false }
