package wingd

import (
	"math"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sparkwing-dev/sparkwing/internal/admission"
)

type countingHostSampler struct {
	stat  HostStat
	calls int
}

type blockingOwnedCPUSampler struct {
	started  chan []int
	release  chan struct{}
	fraction float64
}

func (s *blockingOwnedCPUSampler) CPUUsage(roots []OwnedRoot, _ float64) (map[int]float64, bool) {
	s.started <- rootPIDsOf(roots)
	<-s.release
	return ownedOnFirstRoot(rootPIDsOf(roots), s.fraction), true
}

type fixedOwnedCPUSampler struct {
	fraction        float64
	measured        bool
	roots           []int
	arbitratedCores float64
}

type pairedHostSampler struct {
	stat            HostStat
	owned           float64
	measured        bool
	pairCalls       int
	hostCalls       int
	arbitratedCores float64
}

func (s *pairedHostSampler) Sample() (HostStat, error) {
	s.hostCalls++
	return s.stat, nil
}

func (s *pairedHostSampler) SampleWithOwned(roots []OwnedRoot, arbitratedCores float64) (HostStat, map[int]float64, bool, error) {
	s.pairCalls++
	s.arbitratedCores = arbitratedCores
	return s.stat, ownedOnFirstRoot(rootPIDsOf(roots), s.owned), s.measured, nil
}

func (s *fixedOwnedCPUSampler) CPUUsage(roots []OwnedRoot, arbitratedCores float64) (map[int]float64, bool) {
	s.roots = rootPIDsOf(roots)
	s.arbitratedCores = arbitratedCores
	return ownedOnFirstRoot(s.roots, s.fraction), s.measured
}

func rootPIDsOf(roots []OwnedRoot) []int {
	pids := make([]int, 0, len(roots))
	for _, root := range roots {
		pids = append(pids, root.PID)
	}
	return pids
}

func ownedOnFirstRoot(pids []int, fraction float64) map[int]float64 {
	if len(pids) == 0 {
		return nil
	}
	return map[int]float64{pids[0]: fraction}
}

func (s *countingHostSampler) Sample() (HostStat, error) {
	s.calls++
	return s.stat, nil
}

const coresEpsilon = 0.01

func TestCapacityRefreshReusesTheHeadroomSample(t *testing.T) {
	d := newHeadroomDaemon(t, 8, 0.2)
	sampler := &countingHostSampler{stat: HostStat{
		TotalCores:       8,
		TotalMemoryBytes: ledgerMemory,
		FreeMemoryBytes:  ledgerMemory,
		LoadMeasured:     true,
		CPUMeasured:      true,
		MemoryMeasured:   true,
	}}
	d.sampler = sampler

	d.refreshHostSample(true)

	if sampler.calls != 1 {
		t.Fatalf("capacity and headroom refresh sampled %d times, want one shared reading", sampler.calls)
	}
}

func TestApplyHeadroom_ExternalCoresAreCoresNotQueuedThreads(t *testing.T) {
	d := newHeadroomDaemon(t, 8, 0.2)
	d.applyHeadroom(HostStat{
		TotalCores:       8,
		TotalMemoryBytes: ledgerMemory,
		FreeMemoryBytes:  ledgerMemory,
		LoadAverage:      8,
		BusyCores:        2,
		LoadMeasured:     true,
		CPUMeasured:      true,
		MemoryMeasured:   true,
	})

	cores := queueRow(t, queueState(t, d), "cores")
	if cores.External != 2 {
		t.Errorf("cores external = %v, want the measured 2: the run queue held 8 threads, 2 cores were busy",
			cores.External)
	}
	if want := 8 - 0.2*8 - 2.0; math.Abs(cores.Available-want) > coresEpsilon {
		t.Errorf("cores available = %v, want %v", cores.Available, want)
	}
}

func TestApplyHeadroom_ExternalCoresStillChargeABusyMachine(t *testing.T) {
	d := newHeadroomDaemon(t, 8, 0.2)
	d.applyHeadroom(HostStat{
		TotalCores:       8,
		TotalMemoryBytes: ledgerMemory,
		FreeMemoryBytes:  ledgerMemory,
		LoadAverage:      8,
		BusyCores:        7.5,
		LoadMeasured:     true,
		CPUMeasured:      true,
		MemoryMeasured:   true,
	})

	cores := queueRow(t, queueState(t, d), "cores")
	if cores.External != 7.5 {
		t.Errorf("cores external = %v, want the measured 7.5", cores.External)
	}
	if cores.Available != 0 {
		t.Errorf("cores available = %v, want 0 on a machine whose cores are consumed", cores.Available)
	}
}

func TestApplyHeadroom_UnreadCPUSubtractsNothing(t *testing.T) {
	d := newHeadroomDaemon(t, 8, 0.2)
	d.applyHeadroom(HostStat{
		TotalCores:       8,
		TotalMemoryBytes: ledgerMemory,
		FreeMemoryBytes:  ledgerMemory,
		LoadAverage:      8,
		LoadMeasured:     true,
		MemoryMeasured:   true,
	})

	cores := queueRow(t, queueState(t, d), "cores")
	if cores.External != 0 {
		t.Errorf("cores external = %v, want 0 when utilization was never read", cores.External)
	}
	if cores.ExternalSource != "unmeasured" {
		t.Errorf("cores external source = %q, want \"unmeasured\"", cores.ExternalSource)
	}
	if want := 8 - 0.2*8; math.Abs(cores.Available-want) > coresEpsilon {
		t.Errorf("cores available = %v, want the whole machine less the reserve, %v", cores.Available, want)
	}
}

func TestApplyHeadroom_MeasuredThenBlindCPUResetsEffectiveExternal(t *testing.T) {
	d := newHeadroomDaemon(t, 8, 0.2)
	stat := HostStat{
		TotalCores:       8,
		TotalMemoryBytes: ledgerMemory,
		FreeMemoryBytes:  ledgerMemory,
		BusyCores:        4,
		CPUMeasured:      true,
		MemoryMeasured:   true,
	}
	d.applyHeadroom(stat)
	stat.CPUMeasured = false
	d.applyHeadroom(stat)

	cores := queueRow(t, queueState(t, d), "cores")
	if cores.ExternalSource != "unmeasured" {
		t.Fatalf("external source = %q, want unmeasured", cores.ExternalSource)
	}
	if cores.External != 0 {
		t.Fatalf("external cores = %v, want zero after the host sensor went blind", cores.External)
	}
	if want := 8 - 0.2*8; math.Abs(cores.Available-want) > coresEpsilon {
		t.Fatalf("available cores = %v, want %v so telemetry and effective headroom agree", cores.Available, want)
	}
}

func TestApplyHeadroom_LeaseCapacityIsNotExecution(t *testing.T) {
	d := newHeadroomDaemon(t, 8, 0.2)
	dec, _, err := d.ledger.Submit(admission.Request{ID: "holder", Cores: 3})
	if err != nil {
		t.Fatalf("submit holder: %v", err)
	}
	if dec.Kind != admission.DecisionGranted {
		t.Fatalf("holder = %s, want %s", dec.Kind, admission.DecisionGranted)
	}
	d.applyHeadroom(HostStat{
		TotalCores:       8,
		TotalMemoryBytes: ledgerMemory,
		FreeMemoryBytes:  ledgerMemory,
		LoadAverage:      8,
		BusyCores:        4,
		LoadMeasured:     true,
		CPUMeasured:      true,
		MemoryMeasured:   true,
	})

	cores := queueRow(t, queueState(t, d), "cores")
	if cores.External != 4 {
		t.Errorf("cores external = %v, want 4: the 3-core lease is capacity, not measured execution", cores.External)
	}
}

func TestRefreshHeadroomSubtractsMeasuredHolderUsageNotLeaseCapacity(t *testing.T) {
	tests := []struct {
		name          string
		hostBusy      float64
		ownedBusy     float64
		ownedMeasured bool
		wantExternal  float64
	}{
		{name: "idle oversized lease", hostBusy: 3, ownedMeasured: true, wantExternal: 3},
		{name: "working holder", hostBusy: 4, ownedBusy: 1, ownedMeasured: true, wantExternal: 3},
		{name: "holder sensor unavailable", hostBusy: 3, wantExternal: 3},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			d := newHeadroomDaemon(t, 8, 0)
			d.sampler = &countingHostSampler{stat: HostStat{
				TotalCores:       8,
				TotalMemoryBytes: ledgerMemory,
				FreeMemoryBytes:  ledgerMemory,
				BusyCores:        tc.hostBusy,
				CPUMeasured:      true,
				MemoryMeasured:   true,
			}}
			owned := &fixedOwnedCPUSampler{fraction: tc.ownedBusy, measured: tc.ownedMeasured}
			d.ownedSampler = owned
			dec, _, err := d.ledger.Submit(admission.Request{ID: "holder", Cores: 4})
			if err != nil || dec.Kind != admission.DecisionGranted {
				t.Fatalf("submit holder = %s, %v", dec.Kind, err)
			}
			d.byRun["holder"] = &conn{runID: "holder", role: roleHolder, pid: 4242}

			d.refreshHeadroom()

			cores := queueRow(t, queueState(t, d), "cores")
			if cores.External != tc.wantExternal {
				t.Errorf("external cores = %v, want %v", cores.External, tc.wantExternal)
			}
			if len(owned.roots) != 1 || owned.roots[0] != 4242 {
				t.Errorf("owned sampler roots = %v, want [4242]", owned.roots)
			}
		})
	}
}

func TestRefreshHeadroomKeepsOwnedCPUAcrossSamePIDHolderReplacement(t *testing.T) {
	d := newHeadroomDaemon(t, 8, 0)
	d.sampler = &countingHostSampler{stat: HostStat{
		TotalCores:       8,
		TotalMemoryBytes: ledgerMemory,
		FreeMemoryBytes:  ledgerMemory,
		BusyCores:        3,
		CPUMeasured:      true,
		MemoryMeasured:   true,
	}}
	owned := &blockingOwnedCPUSampler{
		started:  make(chan []int, 1),
		release:  make(chan struct{}),
		fraction: 3,
	}
	d.ownedSampler = owned
	d.byRun["first"] = &conn{runID: "first", role: roleHolder, pid: 4242}
	done := make(chan struct{})
	go func() {
		d.refreshHeadroom()
		close(done)
	}()

	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(owned.release) }) }
	t.Cleanup(func() { release(); <-done })

	select {
	case roots := <-owned.started:
		if len(roots) != 1 || roots[0] != 4242 {
			t.Fatalf("sampled roots = %v, want [4242]", roots)
		}
	case <-t.Context().Done():
		t.Fatal("owned CPU sampling did not start")
	}
	d.mu.Lock()
	delete(d.byRun, "first")
	d.byRun["second"] = &conn{runID: "second", role: roleHolder, pid: 4242}
	d.mu.Unlock()
	release()
	select {
	case <-done:
	case <-t.Context().Done():
		t.Fatal("headroom refresh did not finish")
	}

	cores := queueRow(t, queueState(t, d), "cores")
	if cores.External != 0 {
		t.Errorf("external cores = %v, want 0: the process tree at that pid is still this daemon's work whichever run holds it, so charging it to the machine bills this daemon for its own run",
			cores.External)
	}
}

func TestRefreshHeadroomUsesOnePairedHostAndOwnedReading(t *testing.T) {
	d := newHeadroomDaemon(t, 8, 0)
	paired := &pairedHostSampler{
		stat: HostStat{
			TotalCores:       8,
			TotalMemoryBytes: ledgerMemory,
			FreeMemoryBytes:  ledgerMemory,
			BusyCores:        4,
			CPUMeasured:      true,
			MemoryMeasured:   true,
		},
		owned:    1,
		measured: true,
	}
	owned := &fixedOwnedCPUSampler{fraction: 8, measured: true}
	d.sampler = paired
	d.ownedSampler = owned
	d.byRun["holder"] = &conn{runID: "holder", role: roleHolder, pid: 4242}

	d.refreshHeadroom()

	cores := queueRow(t, queueState(t, d), "cores")
	if cores.External != 3 {
		t.Fatalf("external cores = %v, want paired host 4 minus owned 1", cores.External)
	}
	if paired.pairCalls != 1 || paired.hostCalls != 0 {
		t.Fatalf("paired calls = %d, ordinary host calls = %d; want one paired snapshot", paired.pairCalls, paired.hostCalls)
	}
	if len(owned.roots) != 0 {
		t.Fatalf("separate owned sampler received roots %v after paired sampling", owned.roots)
	}
}

func TestNewRejectsPairedHostWithExplicitOwnedCPUSampler(t *testing.T) {
	_, err := New(Config{
		Home:            t.TempDir(),
		Sampler:         &pairedHostSampler{},
		OwnedCPUSampler: &fixedOwnedCPUSampler{},
	})
	if err == nil {
		t.Fatal("New accepted two configured owned CPU authorities")
	}
	for _, field := range []string{"Sampler", "OwnedCPUSampler"} {
		if !strings.Contains(err.Error(), field) {
			t.Fatalf("New error = %q, want conflicting field %q named", err, field)
		}
	}
}

func TestNewHonorsExplicitOwnedCPUSamplerWithDefaultHost(t *testing.T) {
	owned := &fixedOwnedCPUSampler{}
	d, err := New(Config{Home: t.TempDir(), OwnedCPUSampler: owned})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if d.ownedSampler != owned {
		t.Fatal("New replaced the explicit owned CPU sampler")
	}
	if _, paired := d.sampler.(pairedHostOwnedSampler); paired {
		t.Fatal("default host retained paired owned sampling and would ignore the explicit sampler")
	}
}

func TestRefreshHeadroom_OwnedCPUIsBoundedByTheContainerLimitNotTheMachine(t *testing.T) {
	if runtime.NumCPU() < 3 {
		t.Skipf("this machine has %d cores, so a two-core container limit is not smaller than the machine and the two bounds cannot be told apart here",
			runtime.NumCPU())
	}
	d := newHeadroomDaemon(t, 8, 0)
	d.container = newContainerSensor(writeCgroupV2(t, map[string]string{"cpu.max": "200000 100000"}))
	owned := &fixedOwnedCPUSampler{fraction: 1, measured: true}
	d.sampler = &countingHostSampler{stat: HostStat{TotalCores: 64, BusyCores: 4, CPUMeasured: true}}
	d.ownedSampler = owned
	d.byRun["holder"] = &conn{runID: "holder", role: roleHolder, pid: 4242}

	d.refreshHeadroom()

	if owned.arbitratedCores != 2 {
		t.Fatalf("owned sampler was bounded at %v cores; want the container's 2, because the clamp that produces it runs after the sample and a bound at the machine's count admits against cores nobody can grant",
			owned.arbitratedCores)
	}
}

func TestRefreshHeadroom_PairedSamplerIsBoundedByTheContainerLimitToo(t *testing.T) {
	if runtime.NumCPU() < 3 {
		t.Skipf("this machine has %d cores, so a two-core container limit is not smaller than the machine and the two bounds cannot be told apart here",
			runtime.NumCPU())
	}
	d := newHeadroomDaemon(t, 8, 0)
	d.container = newContainerSensor(writeCgroupV2(t, map[string]string{"cpu.max": "200000 100000"}))
	paired := &pairedHostSampler{
		stat:     HostStat{TotalCores: 64, BusyCores: 4, CPUMeasured: true},
		owned:    1,
		measured: true,
	}
	d.sampler = paired
	d.ownedSampler = nil
	d.byRun["holder"] = &conn{runID: "holder", role: roleHolder, pid: 4242}

	d.refreshHeadroom()

	if paired.arbitratedCores != 2 {
		t.Fatalf("paired sampler was bounded at %v cores; want the container's 2",
			paired.arbitratedCores)
	}
}

// The daemon must reach the sampler on a reading with nothing held, because
// that is where the sampler ends the window it was measuring against.
func TestRefreshHeadroom_AReadingWithNothingHeldStillReachesTheSampler(t *testing.T) {
	d := newHeadroomDaemon(t, 8, 0)
	owned := &ownedProcSampler{}
	frozenAt := time.Now().Add(-time.Hour)
	owned.last = map[processIdentity]cpuSample{
		{pid: 10, startTicks: 1000}: {cpuSeconds: 0, at: frozenAt},
	}
	owned.lastAt = frozenAt
	d.sampler = &countingHostSampler{stat: HostStat{TotalCores: 8, BusyCores: 1, CPUMeasured: true}}
	d.ownedSampler = owned

	d.refreshHeadroom()

	owned.mu.Lock()
	kept, moved := owned.last != nil, owned.lastAt.After(frozenAt)
	owned.mu.Unlock()
	if kept || !moved {
		t.Fatalf("after a reading with nothing held: samples kept=%v, clock moved=%v; want the sampler reached and its window ended, because a frozen clock charges a re-held run every interval nobody held it",
			kept, moved)
	}
}
