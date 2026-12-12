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

func TestCPUIntervalQuotaBurst(t *testing.T) {
	start := time.Unix(100, 0)
	end := start.Add(40 * time.Millisecond)
	prior := processCPUReading{owner: 17, ownerSince: start, startTicks: 99, cpuSeconds: 2.5}
	current := prior
	current.cpuSeconds += .03
	by := intervalCPU(map[int]processCPUReading{17: prior}, map[int]processCPUReading{17: current}, nil, nil, start, end, .5)
	if got := by[17] * end.Sub(start).Seconds(); math.Abs(got-.03) > 1e-8 {
		t.Fatalf("credited %.4fs, want 0.0300s from the process counters", got)
	}
}

func TestCPUIntervalFinalCounterTransfer(t *testing.T) {
	start := time.Unix(100, 0)
	enrollment := &commandCounters{At: start.Add(-time.Minute)}
	parent := processCPUReading{owner: 10, startTicks: 5, ownerSince: enrollment.At}
	child := processCPUReading{owner: 10, startTicks: 8, parentPID: 10, parentStartTicks: 5, ownerSince: enrollment.At, registrationAt: enrollment.At, cpuSeconds: 1}
	for _, delay := range []time.Duration{-time.Millisecond, time.Millisecond} {
		before := map[int]processCPUReading{10: parent, 12: child}
		after := map[int]processCPUReading{10: parent, 12: child}
		exit := commandCPUReading{PID: 12, Owner: 10, HeldSince: enrollment.At, StartTicks: 8, Finished: start.Add(delay), registered: enrollment, Seconds: 1.5}
		end := start.Add(time.Second)
		first := intervalCPU(before, after, nil, []commandCPUReading{exit}, start, end, 2)[10]
		reaped := parent
		reaped.reapedSeconds = 1.5
		next := intervalCPU(after, map[int]processCPUReading{10: reaped}, nil, nil, end, end.Add(time.Second), 2)[10]
		if first != .5 || next != 0 {
			t.Fatalf("receipt at %v: credited %.3fs then %.3fs, want 0.5s then zero", delay, first, next)
		}
	}
}
