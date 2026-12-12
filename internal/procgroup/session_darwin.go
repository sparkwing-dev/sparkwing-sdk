//go:build darwin

package procgroup

import (
	"fmt"
	"syscall"

	"golang.org/x/sys/unix"
)

func guardedSessionSupport() error { return nil }

var darwinSessionProcess = unix.SysctlKinfoProcSlice

// ProcessBirth returns the birth token of a process, including an unreaped zombie.
func ProcessBirth(pid int) (string, error) {
	return processSessionBirth(pid, false)
}

func processSessionBirth(pid int, liveOnly bool) (string, error) {
	processes, err := darwinSessionProcess("kern.proc.pid", pid)
	if err != nil {
		return "", err
	}
	if len(processes) != 1 || int(processes[0].Proc.P_pid) != pid || liveOnly && darwinProcessState(processes[0].Proc.P_stat) == "Z" {
		return "", fmt.Errorf("%w: process %d", ErrProcessAbsent, pid)
	}
	return darwinBirthToken(processes[0]), nil
}

func sessionIdentity(pid int) (int, string, error) {
	return darwinSessionIdentity(pid, false)
}

// LiveProcessBirth returns the birth token of a process still executing.
func LiveProcessBirth(pid int) (string, error) {
	_, birth, err := darwinSessionIdentity(pid, true)
	return birth, err
}

func darwinSessionIdentity(pid int, liveOnly bool) (int, string, error) {
	birth, err := processSessionBirth(pid, liveOnly)
	if err != nil {
		return 0, "", err
	}
	sid, err := unix.Getsid(pid)
	if err != nil {
		return 0, "", err
	}
	return sid, birth, nil
}

func signalGuardSession(sessionID int, kill bool) error {
	signal := syscall.SIGTERM
	if kill {
		signal = syscall.SIGKILL
	}
	return signalSession(sessionID, signal)
}
