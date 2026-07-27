package usecase

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
)

type runtimeInput struct {
	event ports.PTYEvent
	err   error
}

// SessionRuntime is the sole serialized coordinator for durable session state,
// PTY effects, retries, and subscriber publication.
type SessionRuntime struct {
	authority *SessionAuthority
	pty       ports.PTYRuntime
	clock     ports.Clock

	requests    chan runtimeRequest
	inputs      chan runtimeInput
	outboxWake  chan struct{}
	done        chan struct{}
	pumpDone    chan struct{}
	cleanupDone chan struct{}
	writeOwner  chan struct{}
	ctx         context.Context
	cancel      context.CancelFunc

	state              ports.RuntimeState
	healthErrCode      ports.RuntimeErrorCode
	healthPersistCode  ports.ErrorCode
	healthRetryAfter   time.Duration
	sequence           uint64
	livePTY            map[domain.ObjectID]domain.ObjectID
	pendingSizes       map[domain.ObjectID]ports.PTYSize
	pendingReconcile   []desiredPTY
	reconcileRetry     retrySchedule
	outboxRetry        retrySchedule
	outboxHead         domain.IntentID
	outboxHeadKnown    bool
	outboxBlocked      bool
	subscriptions      map[uint64]*sessionSubscription
	nextSubscriptionID uint64

	errMu            sync.Mutex
	fatalErr         error
	terminalErr      error
	cleanupOnce      sync.Once
	writeCleanupOnce sync.Once
}

type retrySchedule struct {
	timer          ports.Timer
	next           time.Duration
	errCode        ports.RuntimeErrorCode
	persistErrCode ports.ErrorCode
	retryAfter     time.Duration
}

// NewSessionRuntime takes ownership of authority and pty. It completes one
// deterministic reconciliation pass before returning.
func NewSessionRuntime(ctx context.Context, authority *SessionAuthority, pty ports.PTYRuntime, clock ports.Clock) (*SessionRuntime, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if authority == nil || pty == nil || clock == nil {
		return nil, ports.NewRuntimeError(ports.RuntimeInvariant, errors.New("nil runtime dependency"))
	}
	if err := ctx.Err(); err != nil {
		return nil, composeRuntimeConstructionError(err, pty, authority)
	}
	current, err := authority.Current()
	if err != nil {
		return nil, composeRuntimeConstructionError(err, pty, authority)
	}
	desired, err := desiredPTYs(current.Snapshot)
	if err != nil {
		return nil, composeRuntimeConstructionError(err, pty, authority)
	}
	runtimeCtx, cancel := context.WithCancel(context.Background())
	r := &SessionRuntime{
		authority:     authority,
		pty:           pty,
		clock:         clock,
		requests:      make(chan runtimeRequest),
		inputs:        make(chan runtimeInput, 1024),
		outboxWake:    make(chan struct{}, 1),
		done:          make(chan struct{}),
		pumpDone:      make(chan struct{}),
		cleanupDone:   make(chan struct{}),
		writeOwner:    make(chan struct{}, 1),
		ctx:           runtimeCtx,
		cancel:        cancel,
		state:         ports.RuntimeReady,
		livePTY:       make(map[domain.ObjectID]domain.ObjectID),
		pendingSizes:  make(map[domain.ObjectID]ports.PTYSize),
		subscriptions: make(map[uint64]*sessionSubscription),
	}
	r.writeOwner <- struct{}{}
	if reconcileErr := r.reconcile(ctx, desired); reconcileErr != nil {
		cancel()
		return nil, composeRuntimeConstructionError(reconcileErr, pty, authority)
	}
	if len(r.pendingReconcile) != 0 {
		r.state = ports.RuntimeDegraded
	}
	go r.run()
	go r.pumpPTYEvents()
	return r, nil
}

func composeRuntimeConstructionError(primary error, pty ports.PTYRuntime, authority *SessionAuthority) error {
	cleanup := pty.Close(context.Background())
	cleanup = appendCleanup(cleanup, authority.Close())
	return composeCleanupError(primary, cleanup)
}

func (r *SessionRuntime) Done() <-chan struct{} { return r.done }

// Err returns the first fatal runtime error. Cleanup failures never replace it.
func (r *SessionRuntime) Err() error {
	r.errMu.Lock()
	defer r.errMu.Unlock()
	return r.fatalErr
}

func (r *SessionRuntime) run() {
	r.startStateMachine()
	for {
		select {
		case request := <-r.requests:
			if r.handleRequest(request) {
				return
			}
		case input := <-r.inputs:
			if r.shutdownOnError(r.handlePTYInput(input)) {
				return
			}
		case <-r.outboxWake:
			if r.processOutboxAttempt() {
				return
			}
		case <-timerChannel(r.reconcileRetry.timer):
			if r.shutdownOnError(r.retryReconciliation()) {
				return
			}
		case <-timerChannel(r.outboxRetry.timer):
			r.outboxRetry.timer = nil
			if r.processOutboxAttempt() {
				return
			}
		case <-r.ctx.Done():
			r.shutdown(nil)
			return
		}
	}
}

func (r *SessionRuntime) startStateMachine() {
	if len(r.pendingReconcile) != 0 {
		r.scheduleRetry(&r.reconcileRetry)
		r.refreshHealth()
	}
	r.kickOutbox()
}

func (r *SessionRuntime) retryReconciliation() error {
	r.reconcileRetry.timer = nil
	current, err := r.authority.Current()
	if err != nil {
		return err
	}
	if err := r.prunePendingReconcile(current.Snapshot); err != nil {
		return err
	}
	if err := r.reconcile(r.ctx, r.pendingReconcile); err != nil {
		return err
	}
	if len(r.pendingReconcile) != 0 {
		r.scheduleRetry(&r.reconcileRetry)
		r.refreshHealth()
		return nil
	}
	r.resetRetry(&r.reconcileRetry)
	r.refreshHealth()
	return nil
}

func (r *SessionRuntime) processOutboxAttempt() bool {
	err := r.processOutboxHead(r.ctx)
	if err == nil || !isFatalRuntimeError(err) {
		return false
	}
	r.shutdown(fatalRuntimeError(err))
	return true
}

func (r *SessionRuntime) shutdownOnError(err error) bool {
	if err == nil {
		return false
	}
	r.shutdown(fatalRuntimeError(err))
	return true
}
