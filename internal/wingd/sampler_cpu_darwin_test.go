package wingd

import (
	"math"
	"net/http"
	"testing"
	"time"

	"github.com/sparkwing-dev/sparkwing/internal/procgroup"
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

func TestMachCPUSettlesExitAtHostEndpoint(t *testing.T) {
	d := newHTTPAdmissionTest(t, &admissionMemoryStore{})
	p := &platformSampler{}
	holder, worker := newIntervalWorker(t), newIntervalWorker(t)
	in := admissionTestInput(t, "holder", .25)
	in.RootPID, in.Request.PID, in.ProcessBirth = holder.cmd.Process.Pid, holder.cmd.Process.Pid, holder.birth
	grant := admissionResponse(t, admissionHTTPCall(t, d, http.MethodPost, "/requests", in))
	report := func(done bool) {
		admissionResponse(t, admissionHTTPCall(t, d, http.MethodPost, "/requests/"+grant.ID+"/command", map[string]any{"pid": worker.cmd.Process.Pid, "process_birth": worker.birth, "finished": done}))
	}
	report(false)
	poll := func(collect func() (processCensus, bool)) float64 {
		t.Helper()
		st, _, _, err := d.sampleNativeInterval(p, 2, collect)
		if err != nil {
			t.Fatal(err)
		}
		return st.ownedBusyCores * st.CPUWindowEnd.Sub(st.CPUWindowStart).Seconds()
	}
	poll(readProcessCensus)
	baseline := p.previous[worker.cmd.Process.Pid].cpuSeconds
	waitCPUInterval(t, p)
	original := readMachCPU
	t.Cleanup(func() { readMachCPU = original })
	readMachCPU = func() (func() (machCPUTicks, bool), error) {
		readMachCPU = original
		worker.send(t, "burn")
		worker.expect(t, "done")
		worker.send(t, "exit")
		if err := procgroup.WaitForExit(worker.cmd.Process.Pid); err != nil {
			t.Fatal(err)
		}
		return original()
	}
	first := poll(readProcessCensus)
	report(true)
	if err := worker.cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	want := (worker.cmd.ProcessState.UserTime() + worker.cmd.ProcessState.SystemTime()).Seconds() - baseline
	waitCPUInterval(t, p)
	next := poll(readProcessCensus)
	if want < .04 || math.Abs(first-want) > .035 || next > .035 {
		t.Fatalf("kernel %.4fs; exit window %.4fs, following window %.4fs", want, first, next)
	}
}
