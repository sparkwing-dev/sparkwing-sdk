//go:build darwin || linux || windows

package procgroup

import (
	"errors"
	"os"
	"os/exec"
	"testing"
)

func TestWaitForExitCodePreservesProcess(t *testing.T) {
	const child = "SPARKWING_TEST_EXIT_CODE_CHILD"
	if os.Getenv(child) == "1" {
		os.Exit(23)
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestWaitForExitCodePreservesProcess$")
	cmd.Env = append(os.Environ(), child+"=1")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	for range 2 {
		code, err := WaitForExitCode(cmd.Process.Pid)
		if err != nil || code != 23 {
			t.Fatalf("held exit status = %d, %v", code, err)
		}
	}
	var exit *exec.ExitError
	if err := cmd.Wait(); !errors.As(err, &exit) || exit.ExitCode() != 23 {
		t.Fatalf("parent reap: %v", err)
	}
}
