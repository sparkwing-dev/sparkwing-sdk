//go:build darwin || linux || windows

package nodehost

import (
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sparkwing-dev/sparkwing/internal/procgroup"
	nodewire "github.com/sparkwing-dev/sparkwing/sparkwing/protocol"
)

func TestMeasuredCommandHelper(t *testing.T) {
	if len(os.Args) < 3 || os.Args[len(os.Args)-2] != "--measurement-child" {
		return
	}
	switch os.Args[len(os.Args)-1] {
	case "exit":
		var digest [sha256.Size]byte
		for range 1 << 20 {
			digest = sha256.Sum256(digest[:])
		}
		runtime.KeepAlive(digest)
		_, _ = os.Stdout.WriteString("done")
		os.Exit(23)
	case "cancel":
		interrupt := make(chan os.Signal, 1)
		signal.Notify(interrupt, os.Interrupt)
		<-interrupt
	case "short":
		os.Exit(0)
	}
}

func measurementRequest(t *testing.T, mode string) nodewire.ExecRequest {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return nodewire.ExecRequest{
		ID: mode, Dir: t.TempDir(), Env: append(os.Environ(), "GORACE=atexit_sleep_ms=0"),
		Argv: []string{exe, "-test.run=^TestMeasuredCommandHelper$", "--", "--measurement-child", mode},
	}
}

func TestCommandResultPrecedesSlowAccounting(t *testing.T) {
	for _, test := range []struct {
		name, child, output string
		exitCode            int
	}{
		{"exit", "exit", "done", 23},
		{"cancel", "cancel", "", -1},
		{"session-close", "cancel", "", -1},
	} {
		t.Run(test.name, func(t *testing.T) {
			req := measurementRequest(t, test.child)
			kill, closed := make(chan struct{}), make(chan struct{})
			signaled := test.child == "cancel"
			registered := make(chan struct{})
			respond := make(chan struct{})
			release := sync.OnceFunc(func() { close(respond) })
			defer release()
			var command *exec.Cmd
			start := func(cmd *exec.Cmd, env []string) (*commandSession, error) {
				command = cmd
				return startHostCommand(cmd, env)
			}
			terminal := make(chan error, 1)
			measure := func(pid int, birth string, finished bool) {
				if !finished {
					close(registered)
					switch test.name {
					case "cancel":
						close(kill)
					case "session-close":
						close(closed)
					}
					<-respond
					return
				}
				identity, err := procgroup.ProcessBirth(pid)
				if err == nil && (identity == "" || identity != birth) {
					err = errors.New("terminal process identity changed")
				}
				if err == nil {
					var code int
					code, err = procgroup.WaitForExitCode(pid)
					if err == nil && !signaled && code != test.exitCode {
						err = errors.New("kernel exit code " + strconv.Itoa(code))
					}
				}
				terminal <- err
			}
			result := make(chan nodewire.ExecDone, 1)
			sessions := make(chan *commandSession, 1)
			var output strings.Builder
			go func() {
				done, session := runHostCommandStarted(req, nil, kill, closed, func(stream string, data []byte, _ bool) error {
					if stream == "stdout" {
						output.Write(data)
					}
					return nil
				}, measure, start)
				result <- done
				sessions <- session
			}()
			deadline, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			select {
			case <-registered:
			case <-deadline.Done():
				t.Fatal("registration did not start")
			}
			select {
			case done := <-result:
				if done.ExitCode != test.exitCode || done.Signaled != signaled || output.String() != test.output {
					t.Fatalf("command result %+v, output %q", done, &output)
				}
			case <-deadline.Done():
				t.Fatal("slow registration blocked the SDK result")
			}
			session := <-sessions
			joined := make(chan error, 1)
			go func() { joined <- endCommandSessions([]*commandSession{session}) }()
			select {
			case err := <-joined:
				t.Fatalf("released the command before its terminal receipt: %v", err)
			default:
			}
			release()
			if err := <-terminal; err != nil {
				t.Fatal(err)
			}
			if err := <-joined; err != nil {
				t.Fatal(err)
			}
			if command.ProcessState == nil || session.signaled(command.ProcessState.ExitCode()) != signaled || !signaled && (command.ProcessState.ExitCode() != test.exitCode || command.ProcessState.UserTime() <= 0) {
				t.Fatalf("reaped kernel accounting: %+v", command.ProcessState)
			}
		})
	}
}

func TestDeferredCommandReapsApplyBackpressure(t *testing.T) {
	for i := 1; i < cap(pendingCommandReaps); i++ {
		pendingCommandReaps <- struct{}{}
	}
	defer func() {
		for i := 1; i < cap(pendingCommandReaps); i++ {
			<-pendingCommandReaps
		}
	}()
	req := measurementRequest(t, "short")
	respond := make(chan struct{})
	release := sync.OnceFunc(func() { close(respond) })
	defer release()
	observing := make(chan struct{}, 2)
	measure := func(_ int, _ string, finished bool) {
		if finished {
			observing <- struct{}{}
			<-respond
		}
	}
	sessions := make(chan *commandSession, 2)
	go func() {
		for range 2 {
			_, session := runHostCommand(req, nil, nil, nil, func(string, []byte, bool) error { return nil }, measure)
			sessions <- session
		}
	}()
	deadline, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var first *commandSession
	select {
	case first = <-sessions:
	case <-deadline.Done():
		t.Fatal("first command could not return within the limit")
	}
	for range 2 {
		select {
		case <-observing:
		case <-deadline.Done():
			t.Fatal("terminal observation did not start")
		}
	}
	select {
	case <-sessions:
		t.Fatal("returned a second command while every kernel record slot was occupied")
	default:
	}
	release()
	if err := endCommandSessions([]*commandSession{first, <-sessions}); err != nil {
		t.Fatal(err)
	}
	if len(pendingCommandReaps) != cap(pendingCommandReaps)-1 {
		t.Fatal("command observation retained its slot")
	}
}
