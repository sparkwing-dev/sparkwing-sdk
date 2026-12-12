//go:build darwin

package wingd

import (
	"fmt"
	"sync"

	"github.com/ebitengine/purego"
)

type machCPUTicks [4]uint32

type cpuTracker struct {
	previous  machCPUTicks
	seen      bool
	unchanged bool
}

var readMachCPU = sync.OnceValues(func() (func() (machCPUTicks, bool), error) {
	var hostSelf func() uint32
	var hostStatistics func(uint32, int32, *machCPUTicks, *uint32) int32
	for _, symbol := range []struct {
		name string
		fn   any
	}{{"mach_host_self", &hostSelf}, {"host_statistics", &hostStatistics}} {
		addr, err := purego.Dlsym(purego.RTLD_DEFAULT, symbol.name)
		if err != nil {
			return nil, fmt.Errorf("look up %s: %w", symbol.name, err)
		}
		purego.RegisterFunc(symbol.fn, addr)
	}
	host := hostSelf()
	return func() (machCPUTicks, bool) {
		var ticks machCPUTicks
		count := uint32(len(ticks))
		const hostCPULoadInfo = 3
		ok := hostStatistics(host, hostCPULoadInfo, &ticks, &count) == 0 && count == uint32(len(ticks))
		return ticks, ok
	}, nil
})

func (c *cpuTracker) busyCores(totalCores float64) (float64, bool) {
	c.unchanged = false
	read, err := readMachCPU()
	if err != nil {
		return 0, false
	}
	ticks, ok := read()
	if !ok {
		c.seen = false
		return 0, false
	}
	prior, seen := c.previous, c.seen
	c.previous, c.seen = ticks, true
	if !seen {
		return 0, false
	}
	c.unchanged = ticks == prior
	var delta cpuTotals
	for state, counter := range ticks {
		// safety: Mach exposes wrapping 32-bit counters in user, system, idle, nice order.
		elapsed := float64(counter - prior[state])
		delta.total += elapsed
		if state != 2 {
			delta.busy += elapsed
		}
	}
	return busyCoresFromTotals(cpuTotals{}, delta, totalCores)
}
