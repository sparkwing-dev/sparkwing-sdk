//go:build linux

package procgroup

import (
	"errors"
	"unsafe"

	"golang.org/x/sys/unix"
)

func waitLeaderExit(pid int) error {
	_, err := leaderExit(pid, unix.WEXITED|unix.WNOWAIT)
	return err
}

// WaitForExitCode reads the native exit status without reaping the child.
func WaitForExitCode(pid int) (int, error) {
	info, err := leaderExit(pid, unix.WEXITED|unix.WNOWAIT)
	const cldExited = 1
	if err != nil || info.Code != cldExited {
		return -1, err
	}
	// safety: Linux aligns siginfo_t's payload to a native word after its three
	// header ints. For SIGCHLD the payload contains pid, uid, then exit status.
	type childSignal struct {
		_      [3]int32
		_      [unsafe.Sizeof(uintptr(0)) / 8]int32
		_      [2]int32
		status int32
	}
	// #nosec G103 -- reads the SIGCHLD variant of the kernel siginfo_t union
	return int((*childSignal)(unsafe.Pointer(&info)).status), nil
}

func leaderExitedNow(pid int) (bool, error) {
	info, err := leaderExit(pid, unix.WEXITED|unix.WNOHANG|unix.WNOWAIT)
	return info.Signo != 0, err
}

func leaderExit(pid, options int) (unix.Siginfo, error) {
	for {
		var info unix.Siginfo
		err := unix.Waitid(unix.P_PID, pid, &info, options, nil)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		return info, err
	}
}
