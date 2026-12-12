//go:build darwin

package procgroup

import (
	"errors"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

func waitLeaderExit(pid int) error {
	_, err := WaitForExitCode(pid)
	return err
}

// WaitForExitCode reads the child's native exit code before its parent reaps it.
// A negative code indicates termination by signal.
func WaitForExitCode(pid int) (int, error) {
	info, err := leaderExit(pid, unix.WEXITED|unix.WNOWAIT)
	const cldExited = 1
	if err != nil || info.code != cldExited {
		return -1, err
	}
	return int(info.status), nil
}

func leaderExitedNow(pid int) (bool, error) {
	info, err := leaderExit(pid, unix.WEXITED|unix.WNOHANG|unix.WNOWAIT)
	return info.signo != 0, err
}

// safety: the SIGCHLD fields occupy the first six words of Darwin's siginfo_t.
type childSignalInfo struct {
	signo  int32
	_      int32
	code   int32
	_      [2]int32
	status int32
	_      [128 - 6*4]byte
}

func leaderExit(pid, options int) (childSignalInfo, error) {
	for {
		var info childSignalInfo
		_, _, errno := syscall.Syscall6(
			syscall.SYS_WAITID,
			1,
			uintptr(pid),
			// #nosec G103 -- waitid writes its siginfo_t into this buffer
			uintptr(unsafe.Pointer(&info)),
			uintptr(options),
			0,
			0,
		)
		if errors.Is(errno, syscall.EINTR) {
			continue
		}
		if errno != 0 {
			return info, errno
		}
		return info, nil
	}
}
