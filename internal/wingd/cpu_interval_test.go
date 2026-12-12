package wingd

import (
	"math"
	"net/http"
	"testing"
	"time"
)

func TestCPUIntervalOverlappingHolders(t *testing.T) {
	d := newHTTPAdmissionTest(t, &admissionMemoryStore{})
	now := time.Unix(100, 0)
	d.cfg.Now = func() time.Time { return now }
	grant := func(name string) string {
		now = now.Add(time.Second)
		in := admissionTestInput(t, name, .25)
		return admissionResponse(t, admissionHTTPCall(t, d, http.MethodPost, "/requests", in)).ID
	}
	first := grant("first")
	initial := d.holderSample()[0].HeldSince
	second := grant("second")
	release := func(id string) {
		admissionResponse(t, admissionHTTPCall(t, d, http.MethodDelete, "/requests/"+id, nil))
	}
	release(first)
	if root := d.holderSample()[0]; !root.HeldSince.Equal(initial) {
		t.Fatalf("continuous hold began at %s, want %s", root.HeldSince, initial)
	}
	release(second)
	grant("new")
	if root := d.holderSample()[0]; !root.HeldSince.Equal(now) {
		t.Fatal("a fresh grant inherited the released hold")
	}
}

func TestCPUIntervalReceiptPrecedesParentWait(t *testing.T) {
	start := time.Unix(100, 0)
	parent := processCPUReading{owner: 10, startTicks: 5, ownerSince: start, reapedSeconds: 2}
	for _, prior := range []map[int]processCPUReading{nil, {10: parent}} {
		after := map[int]processCPUReading{10: parent}
		exit := commandCPUReading{PID: 12, Owner: 10, StartTicks: 8, HeldSince: start, Finished: start.Add(time.Millisecond), Seconds: .5, parentReapedSeconds: 2, registered: &commandCounters{At: start}, parentChain: []processIdentity{{10, 5}}}
		end := start.Add(time.Second)
		if got := intervalCPU(prior, after, nil, []commandCPUReading{exit}, start, end, 2)[10]; got != .5 {
			t.Fatalf("receipt credited %.3fs, want 0.5s", got)
		}
		reaped := parent
		reaped.reapedSeconds += .7
		if got := intervalCPU(after, map[int]processCPUReading{10: reaped}, nil, nil, end, end.Add(time.Second), 2)[10]; math.Abs(got-.2) > 1e-8 {
			t.Fatalf("parent credited %.3fs, want 0.2s from its other child", got)
		}
	}
}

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

func TestCPUIntervalNewChildQuotaBurst(t *testing.T) {
	start := time.Unix(100, 0)
	end := start.Add(40 * time.Millisecond)
	child := processCPUReading{owner: 17, ownerSince: start, anchorSince: start, earliestBirth: start.Add(time.Millisecond), startTicks: 9, cpuSeconds: .03}
	by := intervalCPU(nil, map[int]processCPUReading{21: child}, nil, nil, start, end, 1)
	if got := by[17] * end.Sub(start).Seconds(); math.Abs(got-.03) > 1e-8 {
		t.Fatalf("new child used 30 ms on one logical CPU, credited %.4fs", got)
	}
}

func TestCPUIntervalFinalCounterTransfer(t *testing.T) {
	start := time.Unix(100, 0)
	enrollment := &commandCounters{At: start.Add(-time.Minute)}
	parent := processCPUReading{owner: 10, startTicks: 5, ownerSince: enrollment.At}
	child := processCPUReading{owner: 10, startTicks: 8, parentPID: 10, parentStartTicks: 5, ownerSince: enrollment.At, registrationAt: enrollment.At, cpuSeconds: 1}
	for _, exitOffset := range []time.Duration{-time.Millisecond, time.Millisecond} {
		before := map[int]processCPUReading{10: parent, 12: child}
		after := map[int]processCPUReading{10: parent, 12: child}
		exit := commandCPUReading{PID: 12, Owner: 10, HeldSince: enrollment.At, StartTicks: 8, Finished: start.Add(exitOffset), registered: enrollment, Seconds: 1.5}
		end := start.Add(time.Second)
		first := intervalCPU(before, after, nil, []commandCPUReading{exit}, start, end, 2)[10]
		reaped := parent
		reaped.reapedSeconds = 1.5
		next := intervalCPU(after, map[int]processCPUReading{10: reaped}, nil, nil, end, end.Add(time.Second), 2)[10]
		want := 0.
		if exitOffset > 0 {
			want = .5
		}
		if first != want || next != 0 {
			t.Fatalf("exit %v from interval start: credited %.3fs then %.3fs, want %.3fs then zero", exitOffset, first, next, want)
		}
	}
}

func TestCPUIntervalReceiptBeforeChildAppears(t *testing.T) {
	start := time.Unix(100, 0)
	parent := processCPUReading{owner: 10, startTicks: 5, ownerSince: start}
	child := processCPUReading{owner: 10, startTicks: 8, ownerSince: start, parentPID: 10, parentStartTicks: 5, cpuSeconds: .5}
	exit := commandCPUReading{PID: 12, Owner: 10, StartTicks: 8, HeldSince: start, Finished: start.Add(time.Millisecond), Seconds: .5, registered: &commandCounters{At: start}, parentChain: []processIdentity{{10, 5}}}
	before := map[int]processCPUReading{10: parent}
	sample := func(after map[int]processCPUReading, exits []commandCPUReading, want float64) {
		t.Helper()
		end := start.Add(time.Second)
		if got := intervalCPU(before, after, nil, exits, start, end, 2)[10]; got != want {
			t.Fatalf("interval ending %s: credited %.3fs, want %.3fs", end, got, want)
		}
		before, start = after, end
	}
	sample(map[int]processCPUReading{10: parent}, []commandCPUReading{exit}, .5)
	parent.reapedSeconds = .25
	sample(map[int]processCPUReading{10: parent, 12: child}, nil, .25)
	parent.reapedSeconds += .5
	sample(map[int]processCPUReading{10: parent}, nil, 0)
	parent.reapedSeconds += .25
	sample(map[int]processCPUReading{10: parent}, nil, .25)
}

func TestCPUIntervalSiblingReapedBeforeReceipt(t *testing.T) {
	start := time.Unix(100, 0)
	parent := processCPUReading{owner: 10, startTicks: 5, ownerSince: start, reapedSeconds: 1}
	before := map[int]processCPUReading{10: parent}
	parent.reapedSeconds += .75
	after := map[int]processCPUReading{10: parent}
	exit := commandCPUReading{PID: 12, Owner: 10, StartTicks: 8, HeldSince: start, Finished: start.Add(time.Millisecond), Seconds: .5, registered: &commandCounters{At: start}, parentChain: []processIdentity{{10, 5}}, parentReapedSeconds: parent.reapedSeconds}
	end := start.Add(time.Second)
	if got := intervalCPU(before, after, nil, []commandCPUReading{exit}, start, end, 2)[10]; got != 1.25 {
		t.Fatalf("reaped sibling and newly exited command used 1.25s, credited %.3fs", got)
	}
	parent.reapedSeconds += .5
	if got := intervalCPU(after, map[int]processCPUReading{10: parent}, nil, nil, end, end.Add(time.Second), 2)[10]; got != 0 {
		t.Fatalf("command's reap credited %.3fs a second time", got)
	}
}
