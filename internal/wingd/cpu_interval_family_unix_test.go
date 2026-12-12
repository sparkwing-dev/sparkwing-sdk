//go:build darwin || linux

package wingd

import (
	"bufio"
	"fmt"
	"math"
	"net/http"
	"os"
	"strings"
	"syscall"
	"testing"

	"github.com/sparkwing-dev/sparkwing/internal/procenv"
	"github.com/sparkwing-dev/sparkwing/internal/procgroup"
)

func TestCPUIntervalReapedChildAfterRelease(t *testing.T) {
	d := newHTTPAdmissionTest(t, &admissionMemoryStore{})
	holder := newIntervalWorker(t)
	in := admissionTestInput(t, "builder", .25)
	in.RootPID, in.Request.PID, in.ProcessBirth = holder.cmd.Process.Pid, holder.cmd.Process.Pid, holder.birth
	held := admissionResponse(t, admissionHTTPCall(t, d, http.MethodPost, "/requests", in))
	path := "/requests/" + held.ID
	cmd := procenv.HostCommand("/bin/sh", "-c", `sleep 600 &
existing=$!
echo ready
read clean
kill "$existing"
wait "$existing"
echo clean
read start
printf 'burn\nexit\n' | "$1" -test.run='^TestCPUIntervalWorker$' -- interval-worker >/dev/null || exit 1
echo reaped
read stop`, "sh", os.Args[0])
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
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
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			_ = cmd.Wait()
		}
	})
	pid := cmd.Process.Pid
	birth, err := procgroup.ProcessBirth(pid)
	if err != nil {
		t.Fatal(err)
	}
	report := func(done bool) {
		admissionResponse(t, admissionHTTPCall(t, d, http.MethodPost, path+"/command", map[string]any{"pid": pid, "process_birth": birth, "finished": done}))
	}
	out := bufio.NewReader(stdout)
	expect := func(want string) {
		t.Helper()
		if line, err := out.ReadString('\n'); err != nil || strings.TrimSpace(line) != want {
			t.Fatalf("wrapper %q, want %q: %v", line, want, err)
		}
	}
	expect("ready")
	report(false)
	if !d.admissionTickets[held.ID].Commands[pid].Counters.FamilyUncertain {
		t.Fatal("registration missed the existing child")
	}
	if _, err := fmt.Fprintln(stdin, "clean"); err != nil {
		t.Fatal(err)
	}
	expect("clean")
	p := &platformSampler{}
	poll := func() (HostStat, float64) {
		t.Helper()
		st, _, _, err := d.sampleNativeInterval(p, 2, readProcessCensus)
		if err != nil {
			t.Fatal(err)
		}
		return st, st.ownedBusyCores * st.CPUWindowEnd.Sub(st.CPUWindowStart).Seconds()
	}
	poll()
	before := p.previous[pid]
	if _, err := fmt.Fprintln(stdin, "start"); err != nil {
		t.Fatal(err)
	}
	expect("reaped")
	if _, err := fmt.Fprintln(stdin, "stop"); err != nil {
		t.Fatal(err)
	}
	if err := procgroup.WaitForExit(pid); err != nil {
		t.Fatal(err)
	}
	terminal, err := readCommandCPU(pid, birth, true)
	if err != nil {
		t.Fatal(err)
	}
	report(true)
	if err := cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	admissionResponse(t, admissionHTTPCall(t, d, http.MethodDelete, path, nil))
	waitCPUInterval(t, p)
	st, got := poll()
	want := terminal.Seconds - before.cpuSeconds + terminal.reapedSeconds - before.reapedSeconds
	if !st.CPUMeasured || terminal.reapedSeconds < .04 || math.Abs(got-want) > .015 {
		t.Fatalf("released lease: credited %.4fs, kernel %.4fs including %.4fs reaped", got, want, terminal.reapedSeconds)
	}
	waitCPUInterval(t, p)
	_, again := poll()
	if again != 0 {
		t.Fatalf("credited a released job twice: %.4fs", again)
	}
}
