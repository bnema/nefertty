package usecase

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
)

type runtimeRequestKind uint8

const (
	runtimeCurrent runtimeRequestKind = iota + 1
	runtimeState
	runtimeApply
	runtimeWrite
	runtimeResize
	runtimeSubscribe
	runtimeUnsubscribe
	runtimeClose
)

type runtimeRequest struct {
	kind       runtimeRequestKind
	ctx        context.Context
	command    domain.VersionedCommand
	ptyID      domain.ObjectID
	data       []byte
	size       ports.PTYSize
	subscriber uint64
	response   chan runtimeResponse
}

type runtimeResponse struct {
	state        ports.PersistedState
	runtimeState ports.RuntimeState
	subscription ports.SessionSubscription
	err          error
}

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

	requests   chan runtimeRequest
	inputs     chan runtimeInput
	outboxWake chan struct{}
	done       chan struct{}
	pumpDone   chan struct{}
	ctx        context.Context
	cancel     context.CancelFunc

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

	errMu       sync.Mutex
	fatalErr    error
	terminalErr error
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
		ctx:           runtimeCtx,
		cancel:        cancel,
		state:         ports.RuntimeReady,
		livePTY:       make(map[domain.ObjectID]domain.ObjectID),
		pendingSizes:  make(map[domain.ObjectID]ports.PTYSize),
		subscriptions: make(map[uint64]*sessionSubscription),
	}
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

func (r *SessionRuntime) Current(ctx context.Context) (ports.PersistedState, error) {
	response, err := r.call(ctx, runtimeRequest{kind: runtimeCurrent})
	return response.state, err
}

// State returns the coordinator's current public health state.
func (r *SessionRuntime) State(ctx context.Context) (ports.RuntimeState, error) {
	response, err := r.call(ctx, runtimeRequest{kind: runtimeState})
	return response.runtimeState, err
}

func (r *SessionRuntime) Apply(ctx context.Context, command domain.VersionedCommand) (ports.PersistedState, error) {
	response, err := r.call(ctx, runtimeRequest{kind: runtimeApply, command: command})
	return response.state, err
}

func (r *SessionRuntime) WritePTY(ctx context.Context, ptyID domain.ObjectID, data []byte) error {
	owned := append([]byte(nil), data...)
	_, err := r.call(ctx, runtimeRequest{kind: runtimeWrite, ptyID: ptyID, data: owned})
	return err
}

func (r *SessionRuntime) ResizePTY(ctx context.Context, ptyID domain.ObjectID, size ports.PTYSize) error {
	_, err := r.call(ctx, runtimeRequest{kind: runtimeResize, ptyID: ptyID, size: size})
	return err
}

func (r *SessionRuntime) Subscribe(ctx context.Context) (ports.SessionSubscription, error) {
	response, err := r.call(ctx, runtimeRequest{kind: runtimeSubscribe})
	return response.subscription, err
}

func (r *SessionRuntime) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-r.done:
		return r.getTerminalErr()
	default:
	}
	_, err := r.call(ctx, runtimeRequest{kind: runtimeClose})
	if err != nil {
		select {
		case <-r.done:
			return r.getTerminalErr()
		default:
			return err
		}
	}
	select {
	case <-r.done:
		return r.getTerminalErr()
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *SessionRuntime) call(ctx context.Context, request runtimeRequest) (runtimeResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	request.ctx = ctx
	responseCapacity := 1
	if request.kind == runtimeSubscribe {
		responseCapacity = 0
	}
	request.response = make(chan runtimeResponse, responseCapacity)
	select {
	case r.requests <- request:
	case <-r.done:
		return runtimeResponse{}, r.closedError()
	case <-ctx.Done():
		return runtimeResponse{}, ctx.Err()
	}
	select {
	case response := <-request.response:
		if err := ctx.Err(); err != nil {
			r.closeAbandonedResponse(response)
			return runtimeResponse{}, err
		}
		return response, response.err
	case <-r.done:
		select {
		case response := <-request.response:
			r.closeAbandonedResponse(response)
		default:
		}
		return runtimeResponse{}, r.closedError()
	case <-ctx.Done():
		return runtimeResponse{}, ctx.Err()
	}
}

func (r *SessionRuntime) closeAbandonedResponse(response runtimeResponse) {
	if response.subscription != nil {
		_ = response.subscription.Close()
	}
}

func (r *SessionRuntime) run() {
	if len(r.pendingReconcile) != 0 {
		r.scheduleRetry(&r.reconcileRetry)
		r.refreshHealth()
	}
	r.kickOutbox()
	for {
		select {
		case request := <-r.requests:
			if r.handleRequest(request) {
				return
			}
		case input := <-r.inputs:
			if err := r.handlePTYInput(input); err != nil {
				r.shutdown(fatalRuntimeError(err), context.Background())
				return
			}
		case <-r.outboxWake:
			if err := r.processOutboxHead(r.ctx); err != nil && isFatalRuntimeError(err) {
				r.shutdown(fatalRuntimeError(err), context.Background())
				return
			}
		case <-timerChannel(r.reconcileRetry.timer):
			r.reconcileRetry.timer = nil
			current, err := r.authority.Current()
			if err != nil {
				r.shutdown(fatalRuntimeError(err), context.Background())
				return
			}
			if err := r.prunePendingReconcile(current.Snapshot); err != nil {
				r.shutdown(fatalRuntimeError(err), context.Background())
				return
			}
			if err := r.reconcile(r.ctx, r.pendingReconcile); err != nil {
				r.shutdown(fatalRuntimeError(err), context.Background())
				return
			}
			if len(r.pendingReconcile) != 0 {
				r.scheduleRetry(&r.reconcileRetry)
				r.refreshHealth()
			} else {
				r.resetRetry(&r.reconcileRetry)
				r.refreshHealth()
			}
		case <-timerChannel(r.outboxRetry.timer):
			r.outboxRetry.timer = nil
			if err := r.processOutboxHead(r.ctx); err != nil && isFatalRuntimeError(err) {
				r.shutdown(fatalRuntimeError(err), context.Background())
				return
			}
		case <-r.ctx.Done():
			r.shutdown(nil, context.Background())
			return
		}
	}
}

func (r *SessionRuntime) handleRequest(request runtimeRequest) bool {
	select {
	case <-request.ctx.Done():
		if request.kind == runtimeSubscribe {
			return false
		}
		request.response <- runtimeResponse{err: request.ctx.Err()}
		return false
	default:
	}
	var response runtimeResponse
	switch request.kind {
	case runtimeCurrent:
		response.state, response.err = r.authority.Current()
	case runtimeState:
		response.runtimeState = r.state
	case runtimeApply:
		response.state, response.err = r.authority.Apply(request.command)
		if response.err == nil {
			response.err = r.prunePendingReconcile(response.state.Snapshot)
			if response.err == nil {
				response.err = r.publishSnapshot(response.state)
			}
			if response.err == nil {
				r.refreshHealth()
			}
			request.response <- response
			if response.err != nil && isFatalRuntimeError(response.err) {
				r.shutdown(fatalRuntimeError(response.err), context.Background())
				return true
			}
			r.kickOutbox()
			return false
		}
	case runtimeWrite:
		response.err = r.pty.Write(request.ctx, request.ptyID, request.data)
	case runtimeResize:
		response.err = r.resizePTY(request.ctx, request.ptyID, request.size)
	case runtimeSubscribe:
		subscription, err := r.newSubscription(request.ctx)
		response.err = err
		if subscription != nil {
			response.subscription = subscription
		}
		select {
		case request.response <- response:
		case <-request.ctx.Done():
			if subscription != nil {
				r.closeSubscription(subscription.id)
			}
		case <-r.ctx.Done():
			if subscription != nil {
				r.closeSubscription(subscription.id)
			}
		}
		if response.err != nil && isFatalRuntimeError(response.err) {
			r.shutdown(fatalRuntimeError(response.err), context.Background())
			return true
		}
		return false
	case runtimeUnsubscribe:
		r.closeSubscription(request.subscriber)
	case runtimeClose:
		request.response <- runtimeResponse{}
		r.shutdown(nil, context.Background())
		return true
	default:
		response.err = ports.NewRuntimeError(ports.RuntimeInvariant, errors.New("unknown runtime request"))
	}
	if response.err != nil && isFatalRuntimeError(response.err) {
		request.response <- response
		r.shutdown(fatalRuntimeError(response.err), context.Background())
		return true
	}
	request.response <- response
	return false
}

func (r *SessionRuntime) resizePTY(ctx context.Context, ptyID domain.ObjectID, size ports.PTYSize) error {
	if !size.Valid() {
		return ports.NewRuntimeError(ports.ProtocolViolation, errors.New("invalid pty size"))
	}
	current, err := r.authority.Current()
	if err != nil {
		return err
	}
	desired, err := desiredPTYs(current.Snapshot)
	if err != nil {
		return err
	}
	found := false
	for _, item := range desired {
		if item.PTYID == ptyID {
			found = true
			break
		}
	}
	if !found {
		return ports.NewRuntimeError(ports.PTYNotFound, nil)
	}
	if _, live := r.livePTY[ptyID]; !live {
		r.pendingSizes[ptyID] = size
		return nil
	}
	if err := r.pty.Resize(ctx, ptyID, size); err != nil {
		return err
	}
	r.pendingSizes[ptyID] = size
	return nil
}

func (r *SessionRuntime) pumpPTYEvents() {
	defer close(r.pumpDone)
	for {
		event, err := r.pty.NextEvent(r.ctx)
		select {
		case r.inputs <- runtimeInput{event: event, err: err}:
		case <-r.ctx.Done():
			return
		}
		if err != nil {
			return
		}
	}
}

func (r *SessionRuntime) handlePTYInput(input runtimeInput) error {
	if input.err != nil {
		if r.ctx.Err() != nil {
			return nil
		}
		return input.err
	}
	switch input.event.Kind {
	case ports.PTYEventOutput:
		return r.publishEvent(ports.SessionEvent{Kind: ports.SessionEventPTYOutput, Output: input.event.Output})
	case ports.PTYEventExit:
		return r.handlePTYExit(input.event.Exit)
	default:
		return ports.NewRuntimeError(ports.RuntimeInvariant, errors.New("unknown pty event"))
	}
}

func (r *SessionRuntime) handlePTYExit(exit ports.PTYExit) error {
	if leafID, exists := r.livePTY[exit.PTYID]; exists && leafID != exit.LeafID {
		return ports.NewRuntimeError(ports.RuntimeInvariant, fmt.Errorf("exit leaf %d disagrees with live leaf %d", exit.LeafID, leafID))
	}
	delete(r.livePTY, exit.PTYID)
	if err := r.publishEvent(ports.SessionEvent{Kind: ports.SessionEventPTYExited, Exit: exit}); err != nil {
		return err
	}
	current, err := r.authority.Current()
	if err != nil {
		return err
	}
	node, exists := current.Snapshot.FindNode(exit.LeafID)
	if !exists {
		r.kickOutbox()
		return nil
	}
	if !node.IsShell() || node.PTY() != exit.PTYID {
		return ports.NewRuntimeError(ports.RuntimeInvariant, fmt.Errorf("exit identity disagrees with snapshot"))
	}
	command, err := domain.NewCloseLeaf(exit.LeafID)
	if err != nil {
		return ports.NewRuntimeError(ports.RuntimeInvariant, err)
	}
	state, err := r.authority.Apply(domain.VersionedCommand{ExpectedRevision: current.Snapshot.Revision(), Command: command})
	if err != nil {
		return ports.NewRuntimeError(ports.RuntimeRecoveryRequired, err)
	}
	if err := r.publishSnapshot(state); err != nil {
		return err
	}
	r.kickOutbox()
	return nil
}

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

func (r *SessionRuntime) shutdown(primary error, ctx context.Context) {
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
	cleanup := r.pty.Close(ctx)
	<-r.pumpDone
	cleanup = appendCleanup(cleanup, r.authority.Close())
	terminal := cleanup
	if primary != nil {
		terminal = composeCleanupError(primary, cleanup)
	}
	r.errMu.Lock()
	r.terminalErr = terminal
	r.errMu.Unlock()
	close(r.done)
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
