//go:build darwin || linux || windows

package wingd

import (
	"bufio"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/sparkwing-dev/sparkwing/internal/procenv"
	"github.com/sparkwing-dev/sparkwing/internal/procgroup"
)

func TestCPUIntervalWorker(t *testing.T) {
	if os.Args[len(os.Args)-1] != "interval-worker" {
		return
	}
	data := make([]byte, 1<<20)
	fmt.Println("ready")
	input := bufio.NewScanner(os.Stdin)
	for input.Scan() {
		if input.Text() == "exit" {
			return
		}
		for range 400 {
			data[0] = sha256.Sum256(data)[0]
		}
		fmt.Println("done")
	}
}

type intervalWorker struct {
	cmd   *exec.Cmd
	in    io.WriteCloser
	out   *bufio.Reader
	birth string
}

func newIntervalWorker(t *testing.T) *intervalWorker {
	t.Helper()
	cmd := procenv.HostCommand(os.Args[0], "-test.run=^TestCPUIntervalWorker$", "--", "interval-worker")
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = stdin.Close()
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	birth, err := procgroup.ProcessBirth(cmd.Process.Pid)
	if err != nil {
		t.Fatal(err)
	}
	w := &intervalWorker{cmd, stdin, bufio.NewReader(stdout), birth}
	w.expect(t, "ready")
	return w
}

func (w *intervalWorker) expect(t *testing.T, want string) {
	t.Helper()
	line, err := w.out.ReadString('\n')
	if err != nil || strings.TrimSpace(line) != want {
		t.Fatalf("worker: %q, %v", line, err)
	}
}

func (w *intervalWorker) send(t *testing.T, command string) {
	t.Helper()
	if _, err := fmt.Fprintln(w.in, command); err != nil {
		t.Fatal(err)
	}
}

func TestCPUIntervalRegistrationAndExit(t *testing.T) {
	for _, reaped := range []bool{false, true} {
		t.Run(fmt.Sprintf("reaped=%t", reaped), func(t *testing.T) {
			d := newHTTPAdmissionTest(t, &admissionMemoryStore{})
			p := &platformSampler{}
			holder := newIntervalWorker(t)
			input := admissionTestInput(t, "holder", .25)
			input.RootPID, input.Request.PID, input.ProcessBirth = holder.cmd.Process.Pid, holder.cmd.Process.Pid, holder.birth
			grant := admissionResponse(t, admissionHTTPCall(t, d, http.MethodPost, "/requests", input))
			if grant.Grant == nil {
				t.Fatal("missing holder grant")
			}
			poll := func(collect func() (processCensus, bool)) (HostStat, map[int]float64) {
				t.Helper()
				st, by, _, err := d.sampleNativeInterval(p, 2, collect)
				if err != nil {
					t.Fatal(err)
				}
				return st, by
			}
			poll(readProcessCensus)
			waitCPUInterval(t, p)
			var worker *intervalWorker
			var baseline float64
			report := func(finished bool) {
				admissionResponse(t, admissionHTTPCall(t, d, http.MethodPost, "/requests/"+grant.ID+"/command", map[string]any{"pid": worker.cmd.Process.Pid, "process_birth": worker.birth, "finished": finished}))
			}
			finish := func() {
				worker.send(t, "exit")
				if err := procgroup.WaitForExit(worker.cmd.Process.Pid); err != nil {
					t.Fatal(err)
				}
				// safety: metrics can observe the zombie before accounting receives the exit.
				d.measurementSample()
				report(true)
				if err := worker.cmd.Wait(); err != nil {
					t.Fatal(err)
				}
			}
			st, by := poll(func() (processCensus, bool) {
				rows, ok := readProcessCensus()
				worker = newIntervalWorker(t)
				worker.send(t, "pre-existing work")
				worker.expect(t, "done")
				report(false)
				baseline = d.admissionTickets[grant.ID].Commands[worker.cmd.Process.Pid].Counters.Self
				worker.send(t, "owned work")
				worker.expect(t, "done")
				if reaped {
					finish()
				}
				return rows, ok
			})
			seconds := st.CPUWindowEnd.Sub(st.CPUWindowStart).Seconds()
			owned := st.ownedBusyCores * seconds
			if !st.CPUMeasured || owned < .04 {
				t.Fatalf("newly registered CPU %.4f seconds, host measured %t", owned, st.CPUMeasured)
			}
			var endpoint float64
			if reaped {
				endpoint = (worker.cmd.ProcessState.UserTime() + worker.cmd.ProcessState.SystemTime()).Seconds()
			} else {
				reading, err := inspectCommandCPU(worker.cmd.Process.Pid, worker.birth, commandSampled)
				if err != nil {
					t.Fatal(err)
				}
				endpoint = reading.Seconds
			}
			verified := endpoint - baseline
			if math.Abs(verified-owned) > .035 {
				t.Fatalf("process CPU %.4fs, admission credited %.4fs", verified, owned)
			}
			available := .375
			st.TotalCores = 2
			st.BusyCores = 2 - .25 - available + verified/seconds
			if st.BusyCores > 2 {
				t.Fatal("invalid test pressure")
			}
			d.applyHeadroomSample(st, by, true)
			try := func(name string, n float64, granted bool) {
				req := admissionTestInput(t, name, n)
				req.RootPID, req.Request.PID, req.ProcessBirth = input.RootPID, input.RootPID, input.ProcessBirth
				got := admissionResponse(t, admissionHTTPCall(t, d, http.MethodPost, "/requests", req))
				if (got.Grant != nil) != granted {
					t.Fatalf("request %.3f, state %s", n, got.State)
				}
				admissionResponse(t, admissionHTTPCall(t, d, http.MethodDelete, "/requests/"+got.ID, nil))
			}
			try("above", available+.09, false)
			try("below", available-.09, true)
			if !reaped {
				finish()
			}
			waitCPUInterval(t, p)
			next, _ := poll(readProcessCensus)
			remaining := next.ownedBusyCores * next.CPUWindowEnd.Sub(next.CPUWindowStart).Seconds()
			final := (worker.cmd.ProcessState.UserTime() + worker.cmd.ProcessState.SystemTime()).Seconds()
			if math.Abs(owned+remaining-(final-baseline)) > .035 {
				t.Fatalf("first %.4f + next %.4f, kernel total %.4f", owned, remaining, final-baseline)
			}
		})
	}
}

func TestCPUIntervalSharedRootExit(t *testing.T) {
	for _, reportBeforeSample := range []bool{false, true} {
		t.Run(fmt.Sprintf("reportedBeforeSample=%t", reportBeforeSample), func(t *testing.T) {
			d := newHTTPAdmissionTest(t, &admissionMemoryStore{})
			p := &platformSampler{}
			holder, worker := newIntervalWorker(t), newIntervalWorker(t)
			in := admissionTestInput(t, "holder", .25)
			in.RootPID, in.Request.PID, in.ProcessBirth = holder.cmd.Process.Pid, holder.cmd.Process.Pid, holder.birth
			admissionResponse(t, admissionHTTPCall(t, d, http.MethodPost, "/requests", in))
			shared := admissionTestInput(t, "shared-root", .25)
			shared.RootPID, shared.Request.PID, shared.ProcessBirth = in.RootPID, in.Request.PID, in.ProcessBirth
			grant := admissionResponse(t, admissionHTTPCall(t, d, http.MethodPost, "/requests", shared))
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
			reap := func() {
				report(true)
				if err := worker.cmd.Wait(); err != nil {
					t.Fatal(err)
				}
			}
			first := poll(func() (processCensus, bool) {
				table, ok := readProcessCensus()
				worker.send(t, "burn")
				worker.expect(t, "done")
				worker.send(t, "exit")
				if err := procgroup.WaitForExit(worker.cmd.Process.Pid); err != nil {
					t.Fatal(err)
				}
				if reportBeforeSample {
					reap()
				}
				return table, ok
			})
			if !reportBeforeSample {
				reap()
			}
			d.measurementSample()
			if len(d.admissionTickets[grant.ID].Commands) != 0 {
				t.Fatal("reaped command remained registered on a shared root")
			}
			want := (worker.cmd.ProcessState.UserTime() + worker.cmd.ProcessState.SystemTime()).Seconds() - baseline
			waitCPUInterval(t, p)
			next := poll(readProcessCensus)
			if want < .04 || math.Abs(first-want) > .035 || next > .035 {
				t.Fatalf("kernel %.4fs; exit window %.4fs, following window %.4fs", want, first, next)
			}
		})
	}
}

func waitCPUInterval(t *testing.T, p *platformSampler) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	probe := p.cpu
	for ctx.Err() == nil {
		if _, advanced := probe.busyCores(float64(runtime.NumCPU())); advanced {
			return
		}
		runtime.Gosched()
	}
	t.Fatal("kernel host CPU counters did not advance")
}

func TestCPUIntervalExitAtHostEndpoint(t *testing.T) {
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
	pollAtHostRead := func() float64 {
		t.Helper()
		count := 0
		read := func(c *cpuTracker, cores float64) (float64, bool) {
			if count == 0 {
				worker.send(t, "burn")
				worker.expect(t, "done")
				worker.send(t, "exit")
				if err := procgroup.WaitForExit(worker.cmd.Process.Pid); err != nil {
					t.Fatal(err)
				}
			}
			count++
			return c.busyCores(cores)
		}
		st, _, _, err := d.sampleCPUInterval(p, 2, readProcessCensus, read)
		if err != nil {
			t.Fatal(err)
		}
		if runtime.GOOS == "linux" && count < 2 {
			t.Fatalf("host counter read %d time(s), want at least two after command counters changed", count)
		}
		return st.ownedBusyCores * st.CPUWindowEnd.Sub(st.CPUWindowStart).Seconds()
	}
	first := pollAtHostRead()
	report(true)
	if err := worker.cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	want := (worker.cmd.ProcessState.UserTime() + worker.cmd.ProcessState.SystemTime()).Seconds() - baseline
	outside := newIntervalWorker(t)
	outside.send(t, "burn")
	outside.expect(t, "done")
	waitCPUInterval(t, p)
	next := poll(readProcessCensus)
	if want < .04 || math.Abs(first-want) > .035 || next > .035 {
		t.Fatalf("kernel %.4fs; exit window %.4fs, following window %.4fs", want, first, next)
	}
}
