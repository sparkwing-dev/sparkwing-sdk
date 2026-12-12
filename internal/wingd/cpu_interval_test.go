package wingd

import (
	"math"
	"testing"
	"time"
)

func TestCPUIntervalOwnership(t *testing.T) {
	start := time.Unix(100, 0)
	end := start.Add(time.Second)
	old := start.Add(-time.Minute)
	bind := start.Add(500 * time.Millisecond)
	r := func(parent, owner int, seconds float64) processCPUReading {
		return processCPUReading{startTicks: 5, parentPID: parent, parentStartTicks: 5, owner: owner, ownerSince: old, anchorSince: old, earliestBirth: old, cpuSeconds: seconds, token: "worker"}
	}
	for _, tc := range []struct {
		name           string
		prior, current processCPUReading
		want           float64
	}{
		{"same lease", r(1, 10, 1), r(1, 10, 1.8), .8},
		{"external before enrollment", r(1, 0, 1), r(1, 10, 1.8), .3},
		{"nested registration", r(10, 10, 1), r(10, 20, 1.8), .8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			anchor := r(1, 10, 0)
			anchor.anchor = true
			before := map[int]processCPUReading{10: anchor, 30: tc.prior}
			after := map[int]processCPUReading{10: anchor, 30: tc.current}
			roots := []OwnedRoot{{PID: tc.current.owner, Births: map[int]string{30: "worker"}, registered: map[int]*commandCounters{30: {At: bind, Self: 1.5}}}}
			by := intervalCPU(before, after, roots, nil, start, end, 4)
			if got := sumOwnedCPU(by); math.Abs(got-tc.want) > 1e-9 {
				t.Fatalf("credited %.3fs, want %.3fs", got, tc.want)
			}
		})
	}
}

func TestCPUIntervalChildPredatingEnrollment(t *testing.T) {
	start := time.Unix(100, 0)
	end := start.Add(time.Second)
	held := start.Add(-time.Hour)
	bound := start.Add(500 * time.Millisecond)
	for _, tc := range []struct {
		born time.Time
		want float64
	}{{start.Add(200 * time.Millisecond), 0}, {start.Add(600 * time.Millisecond), .25}} {
		row := processCPUReading{owner: 10, ownerSince: held, anchorSince: bound, startTicks: 3, earliestBirth: tc.born, cpuSeconds: .25}
		got := intervalCPU(nil, map[int]processCPUReading{2: row}, nil, nil, start, end, 4)[10]
		if got != tc.want {
			t.Fatalf("birth %s: got %.2f CPU seconds, want %.2f", tc.born, got, tc.want)
		}
	}
}
