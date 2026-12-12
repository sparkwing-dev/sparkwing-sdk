//go:build !windows && !linux && !darwin

package procgroup

import (
	"errors"
	"time"
)

func waitLeaderExit(pid int) error {
	for {
		processes, err := processTable(false)
		if err != nil {
			return err
		}
		for _, process := range processes {
			if process.PID == pid {
				if len(process.State) > 0 && process.State[0] == 'Z' {
					return nil
				}
				goto sleep
			}
		}
		return nil
	sleep:
		time.Sleep(20 * time.Millisecond)
	}
}

func leaderExitedNow(pid int) (bool, error) {
	processes, err := processTable(false)
	if err != nil {
		return false, err
	}
	for _, process := range processes {
		if process.PID == pid {
			return len(process.State) > 0 && process.State[0] == 'Z', nil
		}
	}
	return true, nil
}

// WaitForExitCode returns errors.ErrUnsupported on this platform.
func WaitForExitCode(int) (int, error) { return -1, errors.ErrUnsupported }
