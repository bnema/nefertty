//go:build linux

package adapters

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"runtime"
	"syscall"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
	"github.com/creack/pty"
	"golang.org/x/sys/unix"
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

type launchAdmission struct {
	ptyID   domain.ObjectID
	pending *pendingPTY
	done    chan struct{}
	size    ports.PTYSize
}

func (s *PTYSupervisor) Ensure(
	ctx context.Context,
	leafID domain.ObjectID,
	ptyID domain.ObjectID,
	size ports.PTYSize,
) (ports.PTYStatus, error) {
	if err := validatePTYIdentity(leafID, ptyID, size); err != nil {
		return ports.PTYStatus{}, err
	}
	for {
		admission, status, wait, err := s.admitLaunch(leafID, ptyID, size)
		if err != nil || status != nil {
			if status == nil {
				return ports.PTYStatus{}, err
			}
			return *status, err
		}
		if admission != nil {
			return s.executeLaunch(ctx, admission)
		}
		select {
		case <-wait:
		case <-ctx.Done():
			return ports.PTYStatus{}, ptyContextError(ctx.Err())
		}
	}
}

func validatePTYIdentity(leafID, ptyID domain.ObjectID, size ports.PTYSize) error {
	if !leafID.Valid() || !ptyID.Valid() {
		return ports.NewRuntimeError(ports.ProtocolViolation, errPTYInvalidIdentity)
	}
	if !size.Valid() {
		return ports.NewRuntimeError(ports.ProtocolViolation, errPTYInvalidSize)
	}
	return nil
}

func (s *PTYSupervisor) admitLaunch(
	leafID domain.ObjectID,
	ptyID domain.ObjectID,
	size ports.PTYSize,
) (*launchAdmission, *ports.PTYStatus, <-chan struct{}, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return nil, nil, nil, io.ErrClosedPipe
	}
	if process := s.processes[ptyID]; process != nil {
		if process.leafID != leafID {
			return nil, nil, nil, ports.NewRuntimeError(ports.RuntimeInvariant, errPTYIdentityConflict)
		}
		status := process.status()
		return nil, &status, nil, nil
	}
	pending := s.pending[ptyID]
	if pending != nil && pending.leafID != leafID {
		return nil, nil, nil, ports.NewRuntimeError(ports.RuntimeInvariant, errPTYIdentityConflict)
	}
	if pending != nil && pending.done != nil {
		return nil, nil, pending.done, nil
	}
	if pending == nil {
		pending = &pendingPTY{leafID: leafID, size: size}
		s.pending[ptyID] = pending
	}
	pending.done = make(chan struct{})
	s.acceptLaunchLocked()
	return &launchAdmission{ptyID: ptyID, pending: pending, done: pending.done, size: size}, nil, nil, nil
}

func (s *PTYSupervisor) executeLaunch(ctx context.Context, admission *launchAdmission) (ports.PTYStatus, error) {
	shell, err := s.resolveShell()
	if err != nil {
		s.completeLaunch(admission, false)
		return ports.PTYStatus{}, ports.NewRuntimeError(ports.PTYUnavailable, err)
	}
	result := make(chan launchResult, 1)
	request := launchRequest{
		cmd:         newPTYCommand(shell),
		waitCommand: s.waitCommand,
		size:        func() ports.PTYSize { return s.pendingLaunchSize(admission) },
		beforeStart: s.beforeStart,
		result:      result,
	}
	select {
	case s.launchRequests <- request:
	case <-ctx.Done():
		s.completeLaunch(admission, false)
		return ports.PTYStatus{}, ptyContextError(ctx.Err())
	}
	select {
	case launched := <-result:
		return s.acceptLaunchResult(ctx, admission, launched)
	case <-ctx.Done():
		go s.collectCanceledLaunch(admission, result)
		return ports.PTYStatus{}, ptyContextError(ctx.Err())
	}
}

func (s *PTYSupervisor) pendingLaunchSize(admission *launchAdmission) ports.PTYSize {
	s.mu.Lock()
	defer s.mu.Unlock()
	if current := s.pending[admission.ptyID]; current == admission.pending {
		return current.size
	}
	return admission.size
}

func (s *PTYSupervisor) acceptLaunchResult(
	ctx context.Context,
	admission *launchAdmission,
	launched launchResult,
) (ports.PTYStatus, error) {
	if launched.err != nil {
		s.completeLaunch(admission, false)
		return ports.PTYStatus{}, ports.NewRuntimeError(ports.PTYUnavailable, launched.err)
	}
	return s.registerLaunched(ctx, admission, launched)
}

func (s *PTYSupervisor) collectCanceledLaunch(admission *launchAdmission, result <-chan launchResult) {
	launched := <-result
	if launched.err == nil {
		<-s.beginLaunchCleanup(launched)
	}
	// Keep the reservation until cleanup completes so a replacement cannot
	// overlap the child accepted on behalf of the canceled caller.
	s.completeLaunch(admission, true)
}

func (s *PTYSupervisor) registerLaunched(
	ctx context.Context,
	admission *launchAdmission,
	launched launchResult,
) (ports.PTYStatus, error) {
	for {
		size, closing, owned := s.launchRegistrationState(admission)
		if !owned {
			return s.rejectLaunched(ctx, admission, launched, errPTYIdentityConflict, true)
		}
		if closing {
			return s.rejectLaunched(ctx, admission, launched, io.ErrClosedPipe, true)
		}
		if err := s.prepareLaunched(launched, size); err != nil {
			return s.rejectLaunched(ctx, admission, launched, err, false)
		}
		status, retry, err := s.commitLaunched(admission, launched, size)
		if retry {
			continue
		}
		if err != nil {
			return s.rejectLaunched(ctx, admission, launched, err, true)
		}
		return status, nil
	}
}

func (s *PTYSupervisor) launchRegistrationState(admission *launchAdmission) (ports.PTYSize, bool, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return admission.pending.size, s.closing, s.pending[admission.ptyID] == admission.pending
}

func (s *PTYSupervisor) prepareLaunched(launched launchResult, size ports.PTYSize) error {
	if err := s.resizeFile(launched.master, &pty.Winsize{Rows: size.Rows, Cols: size.Cols}); err != nil {
		return err
	}
	return unix.SetNonblock(int(launched.master.Fd()), true)
}

func (s *PTYSupervisor) commitLaunched(
	admission *launchAdmission,
	launched launchResult,
	size ports.PTYSize,
) (ports.PTYStatus, bool, error) {
	s.barrier.Lock()
	defer s.barrier.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return ports.PTYStatus{}, false, io.ErrClosedPipe
	}
	if s.pending[admission.ptyID] != admission.pending {
		return ports.PTYStatus{}, false, errPTYIdentityConflict
	}
	if admission.pending.size != size {
		return ports.PTYStatus{}, true, nil
	}
	process := newPTYProcess(admission.pending.leafID, admission.ptyID, size, launched, s.waitCommand)
	s.processes[admission.ptyID] = process
	delete(s.pending, admission.ptyID)
	admission.pending.done = nil
	close(admission.done)
	status := process.status()
	s.startProcess(process)
	s.releaseLaunchLocked()
	return status, false, nil
}

func (s *PTYSupervisor) rejectLaunched(
	ctx context.Context,
	admission *launchAdmission,
	launched launchResult,
	cause error,
	remove bool,
) (ports.PTYStatus, error) {
	cleanup := s.beginLaunchCleanup(launched)
	select {
	case cleanupErr := <-cleanup:
		s.completeLaunch(admission, remove)
		return ports.PTYStatus{}, launchRejectionError(cause, cleanupErr)
	case <-ctx.Done():
		go func() {
			<-cleanup
			s.completeLaunch(admission, remove)
		}()
		return ports.PTYStatus{}, launchRejectionError(cause, ctx.Err())
	}
}

func launchRejectionError(cause, cleanupErr error) error {
	if errors.Is(cause, io.ErrClosedPipe) {
		if cleanupErr == nil {
			return io.ErrClosedPipe
		}
		return errors.Join(cause, cleanupErr)
	}
	joined := errors.Join(cause, cleanupErr)
	if errors.Is(cause, errPTYIdentityConflict) {
		return ports.NewRuntimeError(ports.RuntimeInvariant, joined)
	}
	return ports.NewRuntimeError(ports.PTYUnavailable, joined)
}

func (s *PTYSupervisor) beginLaunchCleanup(launched launchResult) <-chan error {
	result := make(chan error, 1)
	go func() {
		var cleanupErr error
		if err := launched.master.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
			cleanupErr = errors.Join(cleanupErr, err)
		}
		if err := s.signalGroup(launched.pgid, syscall.SIGKILL); err != nil && !errors.Is(err, os.ErrProcessDone) {
			cleanupErr = errors.Join(cleanupErr, err)
		}
		if err := launched.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
			cleanupErr = errors.Join(cleanupErr, err)
		}
		if err := s.waitCommand(launched.cmd); err != nil {
			cleanupErr = errors.Join(cleanupErr, err)
		}
		result <- cleanupErr
	}()
	return result
}

func (s *PTYSupervisor) completeLaunch(admission *launchAdmission, remove bool) {
	s.mu.Lock()
	if s.pending[admission.ptyID] == admission.pending && admission.pending.done == admission.done {
		admission.pending.done = nil
		close(admission.done)
		if remove {
			delete(s.pending, admission.ptyID)
		}
	}
	s.releaseLaunchLocked()
	s.mu.Unlock()
}

func (s *PTYSupervisor) acceptLaunchLocked() {
	if s.launchCount == 0 {
		s.launchIdle = make(chan struct{})
	}
	s.launchCount++
}

func (s *PTYSupervisor) releaseLaunchLocked() {
	s.launchCount--
	if s.launchCount == 0 {
		close(s.launchIdle)
	}
}

func launchLoop(requests <-chan launchRequest, stop <-chan struct{}, done chan<- struct{}) {
	launchLoopWithThreadHooks(requests, stop, done, runtime.LockOSThread, runtime.UnlockOSThread)
}

func launchLoopWithThreadHooks(
	requests <-chan launchRequest,
	stop <-chan struct{},
	done chan<- struct{},
	lockThread func(),
	unlockThread func(),
) {
	lockThread()
	defer func() {
		unlockThread()
		close(done)
	}()
	for {
		select {
		case request := <-requests:
			launchPTY(request)
		case <-stop:
			return
		}
	}
}

func launchPTY(request launchRequest) {
	if request.beforeStart != nil {
		request.beforeStart()
	}
	size := request.size()
	master, err := pty.StartWithAttrs(request.cmd, &pty.Winsize{Rows: size.Rows, Cols: size.Cols}, &syscall.SysProcAttr{
		Setsid: true, Setctty: true, Ctty: 0, Pdeathsig: syscall.SIGKILL,
	})
	if err != nil {
		request.result <- launchResult{err: err}
		return
	}
	pid := request.cmd.Process.Pid
	pgid, err := syscall.Getpgid(pid)
	if err != nil {
		_ = master.Close()
		_ = request.cmd.Process.Kill()
		go func() {
			_ = request.waitCommand(request.cmd)
			request.result <- launchResult{err: err}
		}()
		return
	}
	request.result <- launchResult{master: master, cmd: request.cmd, pid: pid, pgid: pgid}
}

func newPTYCommand(shell shellSpec) *exec.Cmd {
	command := exec.Command(shell.Path)
	command.Args = append([]string(nil), shell.Args...)
	command.Dir = shell.Home
	command.Env = append([]string(nil), shell.Env...)
	return command
}
