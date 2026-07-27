package usecase

import (
	"context"
	"time"

	"github.com/bnema/nefertty/internal/ports"
)

func (r *SessionRuntime) refreshHealth() {
	state, errCode, persistErrCode, retryAfter := r.selectedHealth()
	r.publishHealth(state, errCode, persistErrCode, retryAfter, false)
}

func (r *SessionRuntime) selectedHealth() (ports.RuntimeState, ports.RuntimeErrorCode, ports.ErrorCode, time.Duration) {
	if r.outboxBlocked {
		return ports.RuntimeDegraded, r.outboxRetry.errCode, r.outboxRetry.persistErrCode, r.outboxRetry.retryAfter
	}
	if len(r.pendingReconcile) != 0 {
		return ports.RuntimeDegraded, r.reconcileRetry.errCode, r.reconcileRetry.persistErrCode, r.reconcileRetry.retryAfter
	}
	return ports.RuntimeReady, 0, "", 0
}

func (r *SessionRuntime) publishHealth(state ports.RuntimeState, errCode ports.RuntimeErrorCode, persistErrCode ports.ErrorCode, retryAfter time.Duration, force bool) {
	if !force && state == r.state && errCode == r.healthErrCode && persistErrCode == r.healthPersistCode && retryAfter == r.healthRetryAfter {
		return
	}
	r.state = state
	r.healthErrCode = errCode
	r.healthPersistCode = persistErrCode
	r.healthRetryAfter = retryAfter
	kind := ports.SessionEventRuntimeReady
	if state != ports.RuntimeReady {
		kind = ports.SessionEventRuntimeDegraded
	}
	_ = r.publishEvent(ports.SessionEvent{Kind: kind, Runtime: state, ErrCode: errCode, PersistenceErrCode: persistErrCode, RetryAfter: retryAfter})
}

func (r *SessionRuntime) scheduleRetry(schedule *retrySchedule) {
	if schedule.timer != nil {
		return
	}
	if schedule.next == 0 {
		schedule.next = ports.RetryInitial
	}
	delay := schedule.next
	schedule.timer = r.clock.NewTimer(delay)
	schedule.retryAfter = delay
	if delay < ports.RetryMaximum {
		schedule.next = delay * 2
		if schedule.next > ports.RetryMaximum {
			schedule.next = ports.RetryMaximum
		}
	}
}

func timerChannel(timer ports.Timer) <-chan time.Time {
	if timer == nil {
		return nil
	}
	return timer.C()
}

func (r *SessionRuntime) shutdown(primary error) {
	if primary != nil {
		r.errMu.Lock()
		if r.fatalErr == nil {
			r.fatalErr = primary
		}
		primary = r.fatalErr
		r.errMu.Unlock()
		state := ports.RuntimeDegraded
		if ports.RuntimeCodeOf(primary) == ports.RuntimeRecoveryRequired {
			state = ports.RuntimeStateRecoveryRequired
		}
		r.publishHealth(state, ports.RuntimeCodeOf(primary), ports.CodeOf(primary), 0, true)
	}
	r.cancel()
	r.stopRetry(&r.reconcileRetry)
	r.stopRetry(&r.outboxRetry)
	for id := range r.subscriptions {
		r.closeSubscription(id)
	}
	<-r.pumpDone
	close(r.done)
}

func (r *SessionRuntime) beginCleanup() {
	r.cleanupOnce.Do(func() {
		go func() {
			cleanup := r.pty.Close(context.Background())
			cleanup = appendCleanup(cleanup, r.authority.Close())
			terminal := cleanup
			if primary := r.Err(); primary != nil {
				terminal = composeCleanupError(primary, cleanup)
			}
			r.errMu.Lock()
			r.terminalErr = terminal
			r.errMu.Unlock()
			close(r.cleanupDone)
		}()
	})
}

func (r *SessionRuntime) stopRetry(schedule *retrySchedule) {
	if schedule.timer != nil {
		schedule.timer.Stop()
		schedule.timer = nil
	}
}

func (r *SessionRuntime) resetRetry(schedule *retrySchedule) {
	r.stopRetry(schedule)
	schedule.next = 0
	schedule.errCode = 0
	schedule.persistErrCode = ""
	schedule.retryAfter = 0
}

func (r *SessionRuntime) closedError() error {
	if err := r.Err(); err != nil {
		return err
	}
	return ports.NewError(ports.Closed, nil)
}

func (r *SessionRuntime) getTerminalErr() error {
	r.errMu.Lock()
	defer r.errMu.Unlock()
	return r.terminalErr
}

func appendCleanup(first, second error) error {
	if first == nil {
		return second
	}
	return composeCleanupError(first, second)
}

func isFatalRuntimeError(err error) bool {
	if err == nil {
		return false
	}
	switch ports.RuntimeCodeOf(err) {
	case ports.RuntimeInvariant, ports.RuntimeOverflow, ports.RuntimeRecoveryRequired:
		return true
	}
	switch ports.CodeOf(err) {
	case ports.StorageCommitUncertain, ports.CorruptStore, ports.RecoveryRequired,
		ports.IntentCollision, ports.InvalidIntentID, ports.AckNotHead, ports.PersistedConflict:
		return true
	}
	return false
}

func fatalRuntimeError(err error) error {
	if ports.RuntimeCodeOf(err) != 0 {
		return err
	}
	switch ports.CodeOf(err) {
	case ports.IntentCollision, ports.InvalidIntentID, ports.AckNotHead, ports.PersistedConflict:
		return ports.NewRuntimeError(ports.RuntimeInvariant, err)
	case ports.StorageCommitUncertain, ports.CorruptStore, ports.RecoveryRequired:
		return ports.NewRuntimeError(ports.RuntimeRecoveryRequired, err)
	}
	return ports.NewRuntimeError(ports.RuntimeInvariant, err)
}
