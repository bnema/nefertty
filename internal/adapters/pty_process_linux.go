//go:build linux

package adapters

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"time"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
	"golang.org/x/sys/unix"
)

const ptyReadPollMillis = 100

type ptyProcess struct {
	leafID   domain.ObjectID
	ptyID    domain.ObjectID
	cmd      *exec.Cmd
	master   *os.File
	masterFD int
	pid      int
	pgid     int
	size     ports.PTYSize

	resizeMu        sync.Mutex
	lifecycleMu     sync.Mutex
	commandDone     bool
	workers         int
	finalized       bool
	writeRequests   chan ptyWriteRequest
	writerStop      chan struct{}
	writerStopOnce  sync.Once
	writerDone      chan struct{}
	masterCloseOnce sync.Once
	masterCloseErr  error
	done            chan struct{}
	readerDone      chan struct{}
	waitCommand     func(*exec.Cmd) error
}

type ptyWriteRequest struct {
	ctx    context.Context
	data   []byte
	result chan error
}

func newPTYProcess(
	leafID, ptyID domain.ObjectID,
	size ports.PTYSize,
	launched launchResult,
	waitCommand func(*exec.Cmd) error,
) *ptyProcess {
	return &ptyProcess{
		leafID: leafID, ptyID: ptyID, cmd: launched.cmd, master: launched.master, masterFD: int(launched.master.Fd()),
		pid: launched.pid, pgid: launched.pgid, size: size,
		workers: 2, writeRequests: make(chan ptyWriteRequest), writerStop: make(chan struct{}),
		writerDone: make(chan struct{}), done: make(chan struct{}), readerDone: make(chan struct{}),
		waitCommand: waitCommand,
	}
}

func (process *ptyProcess) stopWriter() {
	process.writerStopOnce.Do(func() { close(process.writerStop) })
}

func (process *ptyProcess) closeMaster() error {
	process.masterCloseOnce.Do(func() { process.masterCloseErr = process.master.Close() })
	return process.masterCloseErr
}

func signalProcessGroup(pgid int, signal syscall.Signal) error {
	err := syscall.Kill(-pgid, signal)
	if errors.Is(err, syscall.ESRCH) {
		return os.ErrProcessDone
	}
	return err
}

func (s *PTYSupervisor) startProcess(process *ptyProcess) {
	go s.readProcess(process)
	go s.writeProcess(process)
	go s.waitProcess(process)
}

func (s *PTYSupervisor) writeProcess(process *ptyProcess) {
	defer func() {
		close(process.writerDone)
		_ = process.closeMaster()
		s.finishProcessWorker(process)
	}()
	for {
		select {
		case <-process.writerStop:
			return
		default:
		}
		select {
		case request := <-process.writeRequests:
			request.result <- s.writeFull(request.ctx, process, request.data)
		case <-process.writerStop:
			return
		}
	}
}

func (s *PTYSupervisor) writeFull(ctx context.Context, process *ptyProcess, data []byte) error {
	for written := 0; written < len(data); {
		if err := ptyWriteInterrupted(ctx, process.writerStop); err != nil {
			return writeRuntimeError(err)
		}
		n, err := s.writeFile(process.master, data[written:])
		if n < 0 || n > len(data)-written {
			return ports.NewRuntimeError(ports.PTYUnavailable, io.ErrShortWrite)
		}
		written += n
		if err == nil {
			if n == 0 {
				return ports.NewRuntimeError(ports.PTYUnavailable, io.ErrShortWrite)
			}
			continue
		}
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if !errors.Is(err, syscall.EAGAIN) && !errors.Is(err, syscall.EWOULDBLOCK) {
			return ports.NewRuntimeError(ports.PTYUnavailable, err)
		}
		if written == len(data) {
			return nil
		}
		if err := s.waitWritable(process.master, ctx, process.writerStop); err != nil {
			return writeRuntimeError(err)
		}
	}
	return nil
}

func writeRuntimeError(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return ports.NewRuntimeError(ports.PTYUnavailable, err)
}

func ptyWriteInterrupted(ctx context.Context, stop <-chan struct{}) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-stop:
		return os.ErrClosed
	default:
		return nil
	}
}

func waitPTYWritable(master *os.File, ctx context.Context, stop <-chan struct{}) error {
	pollFDs := []unix.PollFd{{Fd: int32(master.Fd()), Events: unix.POLLOUT}}
	for {
		if err := ptyWriteInterrupted(ctx, stop); err != nil {
			return err
		}
		pollFDs[0].Revents = 0
		ready, err := unix.Poll(pollFDs, ptyWritePollMillis)
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if err != nil {
			return err
		}
		if ready == 0 {
			continue
		}
		events := pollFDs[0].Revents
		if events&unix.POLLOUT != 0 {
			return nil
		}
		if events&(unix.POLLERR|unix.POLLHUP|unix.POLLNVAL) != 0 {
			return os.ErrClosed
		}
	}
}

func (s *PTYSupervisor) readProcess(process *ptyProcess) {
	defer func() {
		close(process.readerDone)
		s.finishProcessWorker(process)
	}()
	buffer := make([]byte, ports.MaxPTYChunkBytes)
	for {
		n, err := s.readFile(process.master, buffer)
		if n > 0 && !s.publishProcessOutput(process, buffer[:n]) {
			return
		}
		if err == nil || errors.Is(err, syscall.EINTR) {
			continue
		}
		if errors.Is(err, syscall.EAGAIN) || errors.Is(err, syscall.EWOULDBLOCK) {
			err = waitPTYReadable(process.masterFD, process.writerStop)
			if err == nil {
				continue
			}
		}
		if !errors.Is(err, io.EOF) && !errors.Is(err, syscall.EIO) && !errors.Is(err, os.ErrClosed) {
			s.events.fail(ports.NewRuntimeError(ports.PTYUnavailable, err))
			s.stopTerminalProducer(process)
		}
		return
	}
}

func waitPTYReadable(masterFD int, stop <-chan struct{}) error {
	pollFDs := []unix.PollFd{{Fd: int32(masterFD), Events: unix.POLLIN}}
	for {
		select {
		case <-stop:
			return os.ErrClosed
		default:
		}
		pollFDs[0].Revents = 0
		ready, err := unix.Poll(pollFDs, ptyReadPollMillis)
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if err != nil {
			return err
		}
		if ready == 0 {
			continue
		}
		events := pollFDs[0].Revents
		if events&(unix.POLLIN|unix.POLLPRI) != 0 {
			return nil
		}
		if events&(unix.POLLERR|unix.POLLHUP|unix.POLLNVAL) != 0 {
			return os.ErrClosed
		}
	}
}

func (s *PTYSupervisor) publishProcessOutput(process *ptyProcess, data []byte) bool {
	s.barrier.Lock()
	output, appendErr := s.replay.append(process.ptyID, data)
	publishErr := appendErr
	if appendErr != nil {
		s.events.fail(appendErr)
	} else {
		publishErr = s.events.push(ports.PTYEvent{Kind: ports.PTYEventOutput, Output: output})
	}
	s.barrier.Unlock()
	if publishErr == nil {
		return true
	}
	s.stopTerminalProducer(process)
	return false
}

func (s *PTYSupervisor) stopTerminalProducer(process *ptyProcess) {
	if err := s.signalGroup(process.pgid, syscall.SIGKILL); err == nil || errors.Is(err, os.ErrProcessDone) {
		return
	}
	process.stopWriter()
	_ = process.cmd.Process.Kill()
}

func (s *PTYSupervisor) waitProcess(process *ptyProcess) {
	_ = process.waitCommand(process.cmd)
	process.stopWriter()
	if s.markProcessCommandDone(process) {
		s.finalizeProcess(process)
	}
}

func (s *PTYSupervisor) finishProcessWorker(process *ptyProcess) {
	process.lifecycleMu.Lock()
	process.workers--
	ready := process.commandDone && process.workers == 0 && !process.finalized
	if ready {
		process.finalized = true
	}
	process.lifecycleMu.Unlock()
	if ready {
		s.finalizeProcess(process)
	}
}

func (s *PTYSupervisor) markProcessCommandDone(process *ptyProcess) bool {
	process.lifecycleMu.Lock()
	defer process.lifecycleMu.Unlock()
	process.commandDone = true
	if process.workers != 0 || process.finalized {
		return false
	}
	process.finalized = true
	return true
}

func (s *PTYSupervisor) finalizeProcess(process *ptyProcess) {
	s.barrier.Lock()
	s.replay.retire(process.ptyID)
	_ = s.events.push(ports.PTYEvent{Kind: ports.PTYEventExit, Exit: process.exit()})
	s.mu.Lock()
	if s.processes[process.ptyID] == process {
		delete(s.processes, process.ptyID)
	}
	s.mu.Unlock()
	close(process.done)
	s.barrier.Unlock()
}

func (process *ptyProcess) status() ports.PTYStatus {
	return ports.PTYStatus{LeafID: process.leafID, PTYID: process.ptyID, PID: process.pid, PGID: process.pgid, Size: process.size}
}

func (process *ptyProcess) exit() ports.PTYExit {
	exit := ports.PTYExit{LeafID: process.leafID, PTYID: process.ptyID, ExitCode: -1}
	if process.cmd.ProcessState == nil {
		return exit
	}
	exit.ExitCode = process.cmd.ProcessState.ExitCode()
	if status, ok := process.cmd.ProcessState.Sys().(syscall.WaitStatus); ok {
		exit.Signaled = status.Signaled()
	}
	return exit
}

func (s *PTYSupervisor) Terminate(ctx context.Context, ptyID domain.ObjectID) error {
	for {
		process, pendingDone, absent := s.terminationTarget(ptyID)
		if absent {
			return nil
		}
		if process == nil {
			select {
			case <-pendingDone:
				continue
			case <-ctx.Done():
				return ptyContextError(ctx.Err())
			}
		}
		return s.terminateProcess(ctx, process)
	}
}

func (s *PTYSupervisor) terminationTarget(ptyID domain.ObjectID) (*ptyProcess, <-chan struct{}, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	process := s.processes[ptyID]
	pending := s.pending[ptyID]
	if process == nil && pending == nil {
		return nil, nil, true
	}
	if process == nil && pending.done == nil {
		delete(s.pending, ptyID)
		return nil, nil, true
	}
	if process == nil {
		return nil, pending.done, false
	}
	return process, nil, false
}

func (s *PTYSupervisor) terminateProcess(ctx context.Context, process *ptyProcess) error {
	if err := s.signalGroup(process.pgid, syscall.SIGTERM); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return s.fallbackSignalFailure(ctx, process, err)
	}
	timer := time.NewTimer(s.terminationGrace)
	select {
	case <-process.done:
		stopTimer(timer)
		return nil
	case <-timer.C:
		if err := s.signalGroup(process.pgid, syscall.SIGKILL); err != nil && !errors.Is(err, os.ErrProcessDone) {
			return s.fallbackSignalFailure(ctx, process, err)
		}
	case <-ctx.Done():
		stopTimer(timer)
		return ptyContextError(ctx.Err(), s.forceKillProcess(process))
	}
	select {
	case <-process.done:
		return nil
	case <-ctx.Done():
		return ptyContextError(ctx.Err(), s.forceKillProcess(process))
	}
}

func (s *PTYSupervisor) forceKillProcess(process *ptyProcess) error {
	if err := s.signalGroup(process.pgid, syscall.SIGKILL); err == nil || errors.Is(err, os.ErrProcessDone) {
		return nil
	}
	if err := process.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return err
	}
	return nil
}

func (s *PTYSupervisor) fallbackSignalFailure(ctx context.Context, process *ptyProcess, signalErr error) error {
	process.stopWriter()
	var cleanupErr error
	if err := process.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		cleanupErr = errors.Join(cleanupErr, err)
	}
	if err := waitPTYLifecycle(ctx, process.writerDone); err != nil {
		cleanupErr = errors.Join(cleanupErr, err)
	} else if err := process.closeMaster(); err != nil && !errors.Is(err, os.ErrClosed) {
		cleanupErr = errors.Join(cleanupErr, err)
	}
	if err := waitPTYLifecycle(ctx, process.done); err != nil {
		cleanupErr = errors.Join(cleanupErr, err)
	}
	return ptyContextError(signalErr, cleanupErr)
}

func waitPTYLifecycle(ctx context.Context, done <-chan struct{}) error {
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func ptyContextError(errs ...error) error {
	return ports.NewRuntimeError(ports.PTYUnavailable, errors.Join(errs...))
}

func stopTimer(timer *time.Timer) {
	if timer.Stop() {
		return
	}
	select {
	case <-timer.C:
	default:
	}
}
