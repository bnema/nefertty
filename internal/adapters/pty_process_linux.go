//go:build linux

package adapters

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"runtime"
	"sync"
	"syscall"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
	"github.com/creack/pty"
)

type launchRequest struct {
	cmd         *exec.Cmd
	waitCommand func(*exec.Cmd) error
	size        func() ports.PTYSize
	beforeStart func()
	result      chan<- launchResult
}

type launchResult struct {
	master *os.File
	cmd    *exec.Cmd
	pid    int
	pgid   int
	err    error
}

func launchLoop(requests <-chan launchRequest, done chan<- struct{}) {
	launchLoopWithThreadHooks(requests, done, runtime.LockOSThread, runtime.UnlockOSThread)
}

func launchLoopWithThreadHooks(
	requests <-chan launchRequest,
	done chan<- struct{},
	lockThread func(),
	unlockThread func(),
) {
	lockThread()
	defer func() {
		unlockThread()
		close(done)
	}()

	for request := range requests {
		if request.beforeStart != nil {
			request.beforeStart()
		}
		size := request.size()
		master, err := pty.StartWithAttrs(request.cmd, &pty.Winsize{Rows: size.Rows, Cols: size.Cols}, &syscall.SysProcAttr{
			Setsid:    true,
			Setctty:   true,
			Ctty:      0,
			Pdeathsig: syscall.SIGKILL,
		})
		if err != nil {
			request.result <- launchResult{err: err}
			continue
		}
		pid := request.cmd.Process.Pid
		pgid, err := syscall.Getpgid(pid)
		if err != nil {
			_ = master.Close()
			_ = request.cmd.Process.Kill()
			_ = request.waitCommand(request.cmd)
			request.result <- launchResult{err: err}
			continue
		}
		request.result <- launchResult{master: master, cmd: request.cmd, pid: pid, pgid: pgid}
	}
}

type ptyProcess struct {
	leafID domain.ObjectID
	ptyID  domain.ObjectID
	cmd    *exec.Cmd
	master *os.File
	pid    int
	pgid   int
	size   ports.PTYSize

	resizeMu       sync.Mutex
	writeRequests  chan ptyWriteRequest
	writerStop     chan struct{}
	writerStopOnce sync.Once
	writerDone     chan struct{}
	done           chan struct{}
	readerDone     chan struct{}
	waitCommand    func(*exec.Cmd) error
}

type ptyWriteRequest struct {
	ctx    context.Context
	data   []byte
	result chan error
}

func (process *ptyProcess) stopWriter() {
	process.writerStopOnce.Do(func() { close(process.writerStop) })
}

func newPTYCommand(shell shellSpec) *exec.Cmd {
	command := exec.Command(shell.Path)
	command.Args = append([]string(nil), shell.Args...)
	command.Dir = shell.Home
	command.Env = append([]string(nil), shell.Env...)
	return command
}

func signalProcessGroup(pgid int, signal syscall.Signal) error {
	err := syscall.Kill(-pgid, signal)
	if errors.Is(err, syscall.ESRCH) {
		return os.ErrProcessDone
	}
	return err
}
