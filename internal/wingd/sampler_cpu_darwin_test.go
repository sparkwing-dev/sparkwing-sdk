package wingd

import (
	"testing"
	"time"
)

func TestMachCPUCoversExitedExternalWork(t *testing.T) {
	read, err := readMachCPU()
	if err != nil {
		t.Fatal(err)
	}
	ticks := func() machCPUTicks {
		t.Helper()
		counts, ok := read()
		if !ok {
			t.Fatal("Mach host CPU unavailable")
		}
		return counts
	}
	d := newHTTPAdmissionTest(t, &admissionMemoryStore{})
	p := &platformSampler{}
	poll := func() HostStat {
		t.Helper()
		stat, _, _, err := d.sampleNativeInterval(p, 2, readProcessCensus)
		if err != nil {
			t.Fatal(err)
		}
		return stat
	}
	first := ticks()
	poll()
	firstEnd := ticks()
	worker := newIntervalWorker(t)
	worker.send(t, "burn")
	worker.expect(t, "done")
	worker.send(t, "exit")
	if err := worker.cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	ran := worker.cmd.ProcessState.UserTime() + worker.cmd.ProcessState.SystemTime()
	if ran < 40*time.Millisecond {
		t.Fatalf("external worker used %s", ran)
	}
	waitCPUInterval(t, p)
	last := ticks()
	stat := poll()
	lastEnd := ticks()
	var minBusy, maxBusy, minIdle, maxIdle float64
	for i := range first {
		lo, hi := float64(last[i]-firstEnd[i]), float64(lastEnd[i]-first[i])
		if i == 2 {
			minIdle, maxIdle = lo, hi
		} else {
			minBusy += lo
			maxBusy += hi
		}
	}
	low, high := stat.TotalCores*minBusy/(minBusy+maxIdle), stat.TotalCores*maxBusy/(maxBusy+minIdle)
	if !stat.CPUMeasured || stat.ownedBusyCores != 0 || stat.BusyCores < low-.000001 || stat.BusyCores > high+.000001 {
		t.Fatalf("host %.5f cores (measured %t), Mach [%.5f, %.5f], owned %.5f", stat.BusyCores, stat.CPUMeasured, low, high, stat.ownedBusyCores)
	}
}
