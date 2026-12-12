package wingd

import (
	"fmt"
	"sync"
	"time"

	"github.com/ebitengine/purego"
	"golang.org/x/sys/unix"
)

// safety: The kernel expects the rusage_info_v0 layout from sys/resource.h.
type rusageInfoV0 struct {
	UUID                                          [16]byte
	User, System                                  uint64
	PackageIdleWakeups, InterruptWakeups, PageIns uint64
	Wired, Resident, Footprint                    uint64
	Start, Exit                                   uint64
}

// safety: the kernel adds a child's accumulated CPU to its parent when the parent reaps it.
type rusageInfoV1 struct {
	rusageInfoV0
	ChildUser, ChildSystem                                                     uint64
	ChildPackageIdleWakeups, ChildInterruptWakeups, ChildPageIns, ChildElapsed uint64
}

type darwinCPUClock struct {
	usage        func(int32, int32, *rusageInfoV1) int32
	now          func() uint64
	nanosPerTick float64
}

var loadDarwinCPUClock = sync.OnceValues(func() (darwinCPUClock, error) {
	var clock darwinCPUClock
	var timebase func(*[2]uint32) int32
	for _, binding := range []struct {
		name string
		fn   any
	}{{"proc_pid_rusage", &clock.usage}, {"mach_absolute_time", &clock.now}, {"mach_timebase_info", &timebase}} {
		addr, err := purego.Dlsym(purego.RTLD_DEFAULT, binding.name)
		if err != nil {
			return clock, err
		}
		purego.RegisterFunc(binding.fn, addr)
	}
	var ratio [2]uint32
	if timebase(&ratio) != 0 || ratio[0] == 0 || ratio[1] == 0 {
		return clock, fmt.Errorf("invalid Mach timebase %v", ratio)
	}
	clock.nanosPerTick = float64(ratio[0]) / float64(ratio[1])
	return clock, nil
})

func (clock darwinCPUClock) seconds(user, system uint64) float64 {
	return (float64(user) + float64(system)) * clock.nanosPerTick / float64(time.Second)
}

func (clock darwinCPUClock) processUsage(pid int) (rusageInfoV1, bool) {
	var info rusageInfoV1
	result := clock.usage(int32(pid), 1, &info)
	return info, result == 0
}

// safety: ptrace temporarily makes the debugger the tracee’s reported parent.
func darwinTraced(proc unix.KinfoProc) bool {
	const pTraced = 0x00000800
	return proc.Proc.P_flag&pTraced != 0 || proc.Proc.P_oppid != 0
}

func inspectCommandCPU(pid int, token string, phase commandPhase) (commandCPUReading, error) {
	terminal := phase == commandFinished

	proc, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	if err != nil {
		return commandCPUReading{}, err
	}
	birth := proc.Proc.P_starttime
	if fmt.Sprintf("%d:%d", birth.Sec, birth.Usec) != token {
		return commandCPUReading{}, fmt.Errorf("command PID %d changed identity", pid)
	}
	clock, err := loadDarwinCPUClock()
	if err != nil {
		return commandCPUReading{}, err
	}
	familyUncertain := false
	if phase == commandEnrolled {
		rows, complete := darwinProcesses()
		familyUncertain = !complete
		for _, row := range rows {
			if int(row.Eproc.Ppid) == pid {
				familyUncertain = true
				break
			}
		}
	}
	info, ok := clock.processUsage(pid)
	if !ok || terminal && info.Exit == 0 {
		return commandCPUReading{}, fmt.Errorf("command CPU unavailable for PID %d", pid)
	}
	created := time.Unix(birth.Sec, int64(birth.Usec)*1000)
	var parents []processIdentity
	if terminal {
		parents = darwinParentChain(int(proc.Eproc.Ppid), created)
	}
	current, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	if err != nil || current.Proc.P_starttime != birth {
		return commandCPUReading{}, fmt.Errorf("command PID %d changed identity while reading CPU", pid)
	}
	if !terminal {
		return commandCPUReading{PID: pid, Birth: created, StartTicks: uint64(created.UnixMicro()), Seconds: clock.seconds(info.User, info.System), reapedSeconds: clock.seconds(info.ChildUser, info.ChildSystem), familyUncertain: familyUncertain}, nil
	}
	if current.Eproc.Ppid != proc.Eproc.Ppid || darwinTraced(*proc) || darwinTraced(*current) {
		parents = nil
	}
	now := time.Now()
	ticks := clock.now()
	if ticks < info.Exit {
		return commandCPUReading{}, fmt.Errorf("command exit follows the kernel clock")
	}
	return commandCPUReading{
		PID: pid, Birth: created, StartTicks: uint64(created.UnixMicro()),
		Finished:      now.Add(-time.Duration(float64(ticks-info.Exit) * clock.nanosPerTick)),
		Seconds:       clock.seconds(info.User, info.System),
		reapedSeconds: clock.seconds(info.ChildUser, info.ChildSystem), parentChain: parents,
	}, nil
}

func darwinParentChain(pid int, childBirth time.Time) []processIdentity {
	var parents []processIdentity
	for pid > 0 {
		proc, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
		if err != nil || int(proc.Proc.P_pid) != pid {
			break
		}
		start := proc.Proc.P_starttime
		birth := time.Unix(start.Sec, int64(start.Usec)*1000)
		if start.Sec == 0 || !birth.Before(childBirth) {
			break
		}
		parents = append(parents, processIdentity{pid, uint64(birth.UnixMicro())})
		if darwinTraced(*proc) {
			break
		}
		childBirth = birth
		pid = int(proc.Eproc.Ppid)
	}
	return parents
}
