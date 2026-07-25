//go:build linux

package adapters

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/bnema/nefertty/internal/ports"
)

const ptyParentDeathHelper = "NEFERTTY_PTY_PARENT_DEATH_HELPER"

func TestPTYParentDeath(t *testing.T) {
	tests := []struct {
		name string
		run  func(*testing.T)
	}{
		{name: "kills the attached shell leader when its owner is killed", run: testPTYParentDeath},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			test.run(t)
		})
	}
}

func testPTYParentDeath(t *testing.T) {
	shell := writeTestShell(t, "trap '' HUP TERM\nprintf ready\nwhile :; do sleep 1; done")
	command := exec.Command(os.Args[0], "-test.run=^TestPTYParentDeathHelper$")
	command.Env = append(os.Environ(), ptyParentDeathHelper+"=1", "NEFERTTY_PTY_PARENT_DEATH_SHELL="+shell)
	stdout, err := command.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	stderr := &boundedBuffer{limit: 32 << 10}
	command.Stderr = stderr
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	waitResult := make(chan error, 1)
	go func() { waitResult <- command.Wait() }()
	waited := false
	t.Cleanup(func() {
		if command.Process != nil && !waited {
			_ = command.Process.Kill()
		}
		if !waited {
			select {
			case <-waitResult:
				waited = true
			case <-time.After(15 * time.Second):
				t.Errorf("timeout reaping parent-death helper; stderr=%q", stderr.String())
			}
		}
	})

	type pidResult struct {
		line string
		err  error
	}
	pidLine := make(chan pidResult, 1)
	go func() {
		scanner := bufio.NewScanner(stdout)
		if scanner.Scan() {
			pidLine <- pidResult{line: scanner.Text()}
			return
		}
		err := scanner.Err()
		if err == nil {
			err = io.EOF
		}
		pidLine <- pidResult{err: err}
	}()
	var result pidResult
	select {
	case result = <-pidLine:
	case <-time.After(15 * time.Second):
		t.Fatalf("timeout waiting for helper shell PID; stderr=%q", stderr.String())
	}
	if result.err != nil {
		t.Fatalf("read helper shell PID: %v; stderr=%q", result.err, stderr.String())
	}
	pid, err := strconv.Atoi(result.line)
	if err != nil || pid <= 0 {
		t.Fatalf("helper shell PID %q: %v; stderr=%q", result.line, err, stderr.String())
	}
	t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) })

	if err := command.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-waitResult:
		waited = true
		if err == nil {
			t.Fatalf("killed helper Wait() error = nil; stderr=%q", stderr.String())
		}
	case <-time.After(15 * time.Second):
		t.Fatalf("timeout waiting for killed helper; stderr=%q", stderr.String())
	}

	deadline := time.Now().Add(15 * time.Second)
	for {
		err := syscall.Kill(pid, 0)
		if errors.Is(err, syscall.ESRCH) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("shell leader %d survived owner SIGKILL: kill(0) = %v; stderr=%q", pid, err, stderr.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

type boundedBuffer struct {
	mu    sync.Mutex
	data  []byte
	limit int
}

func (buffer *boundedBuffer) Write(data []byte) (int, error) {
	buffer.mu.Lock()
	defer buffer.mu.Unlock()
	written := len(data)
	remaining := buffer.limit - len(buffer.data)
	if remaining > 0 {
		if len(data) > remaining {
			data = data[:remaining]
		}
		buffer.data = append(buffer.data, data...)
	}
	return written, nil
}

func (buffer *boundedBuffer) String() string {
	buffer.mu.Lock()
	defer buffer.mu.Unlock()
	return string(buffer.data)
}

func TestPTYParentDeathHelper(t *testing.T) {
	tests := []struct {
		name string
		run  func(*testing.T)
	}{
		{name: "run helper", run: testPTYParentDeathHelper},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			test.run(t)
		})
	}
}

func testPTYParentDeathHelper(t *testing.T) {
	if os.Getenv(ptyParentDeathHelper) != "1" {
		t.Skip("helper subprocess only")
	}
	shell := os.Getenv("NEFERTTY_PTY_PARENT_DEATH_SHELL")
	supervisor := newPTYSupervisor(supervisorConfig{
		resolveShell: func() (shellSpec, error) {
			return shellSpec{Path: shell, Home: os.TempDir(), Args: []string{"-helper-shell"}, Env: os.Environ()}, nil
		},
		replayLimits: defaultReplayLimits(),
		eventLimit:   maxPTYEvents,
	})
	status, err := supervisor.Ensure(context.Background(), 1, 2, ports.PTYSize{Rows: 24, Cols: 80})
	if err != nil {
		t.Fatal(err)
	}
	awaitPTYOutputContaining(t, supervisor, 2, "ready")
	if _, err := fmt.Fprintln(os.Stdout, status.PID); err != nil {
		t.Fatal(err)
	}
	select {}
}
