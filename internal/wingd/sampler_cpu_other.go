//go:build !darwin && !linux && !windows

package wingd

type cpuTracker struct{ unchanged bool }

func (c *cpuTracker) busyCores(float64) (float64, bool) { return 0, false }
