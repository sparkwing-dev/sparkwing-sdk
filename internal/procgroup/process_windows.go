//go:build windows

package procgroup

import (
	"errors"
	"os/exec"

	"golang.org/x/sys/windows"
)

var errUnsupported = errors.New("exact process-group ownership is unavailable on Windows")

func platformSupport() error { return errUnsupported }

func configure(*exec.Cmd, bool) error { return errUnsupported }

func ignoreTermination() {}

func processTable(bool) ([]Info, error) { return nil, errUnsupported }

func waitLeaderExit(pid int) error {
	return waitProcess(pid, nil)
}

// WaitForExitCode reads the native exit status while the caller retains its process handle.
func WaitForExitCode(pid int) (int, error) {
	var code uint32
	err := waitProcess(pid, &code)
	return int(code), err
}

func waitProcess(pid int, code *uint32) (err error) {
	access := uint32(windows.SYNCHRONIZE)
	if code != nil {
		access |= windows.PROCESS_QUERY_LIMITED_INFORMATION
	}
	handle, err := windows.OpenProcess(access, false, uint32(pid))
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := windows.CloseHandle(handle); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()
	if _, err := windows.WaitForSingleObject(handle, windows.INFINITE); err != nil {
		return err
	}
	if code != nil {
		return windows.GetExitCodeProcess(handle, code)
	}
	return nil
}

func signalTerminate(int, bool, bool) error { return errUnsupported }

func signalKill(int, bool, bool) error { return errUnsupported }

func descendantsEmpty(int, bool, bool) (bool, error) { return false, errUnsupported }

func killLiveLeader(int) (bool, error) { return false, errUnsupported }

func signalOwnedTerminate(int, bool, bool) (bool, error) { return false, errUnsupported }
func terminationCaused(error, bool, bool) bool           { return false }
