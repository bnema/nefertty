package usecase

import (
	"context"
	"errors"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
)

type runtimeRequestKind uint8

const (
	runtimeCurrent runtimeRequestKind = iota + 1
	runtimeState
	runtimeApply
	runtimeWriteFailed
	runtimeResize
	runtimeSubscribe
	runtimeUnsubscribe
	runtimeClose
)

type runtimeRequest struct {
	kind         runtimeRequestKind
	ctx          context.Context
	command      domain.VersionedCommand
	ptyID        domain.ObjectID
	size         ports.PTYSize
	subscriber   uint64
	operationErr error
	response     chan runtimeResponse
}

type runtimeResponse struct {
	state        ports.PersistedState
	runtimeState ports.RuntimeState
	subscription ports.SessionSubscription
	err          error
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
	if ctx == nil {
		ctx = context.Background()
	}
	owned := append([]byte(nil), data...)
	select {
	case <-r.writeOwner:
	case <-r.done:
		return r.closedError()
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { r.writeOwner <- struct{}{} }()
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-r.done:
		return r.closedError()
	default:
	}

	operationCtx, cancel := context.WithCancel(ctx)
	stopRuntimeCancel := context.AfterFunc(r.ctx, cancel)
	defer func() {
		stopRuntimeCancel()
		cancel()
	}()
	if r.ctx.Err() != nil {
		return r.closedError()
	}
	err := r.pty.Write(operationCtx, ptyID, owned)
	if isFatalRuntimeError(err) {
		r.reportFatalWrite(err)
	}
	return err
}

func (r *SessionRuntime) reportFatalWrite(err error) {
	_, _ = r.call(context.Background(), runtimeRequest{kind: runtimeWriteFailed, operationErr: err})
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
	default:
		if _, err := r.call(ctx, runtimeRequest{kind: runtimeClose}); err != nil {
			select {
			case <-r.done:
			default:
				return err
			}
		}
		select {
		case <-r.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	r.beginCleanupAfterWrites()
	select {
	case <-r.cleanupDone:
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
			return runtimeResponse{}, composeCleanupError(err, r.closeAbandonedResponse(response))
		}
		return response, response.err
	case <-r.done:
		var cleanup error
		select {
		case response := <-request.response:
			cleanup = r.closeAbandonedResponse(response)
		default:
		}
		return runtimeResponse{}, composeCleanupError(r.closedError(), cleanup)
	case <-ctx.Done():
		return runtimeResponse{}, ctx.Err()
	}
}

func (r *SessionRuntime) beginCleanupAfterWrites() {
	r.writeCleanupOnce.Do(func() {
		go func() {
			<-r.writeOwner
			r.beginCleanup()
			r.writeOwner <- struct{}{}
		}()
	})
}

func (r *SessionRuntime) closeAbandonedResponse(response runtimeResponse) error {
	if response.subscription == nil {
		return nil
	}
	return response.subscription.Close()
}

func (r *SessionRuntime) handleRequest(request runtimeRequest) bool {
	if r.respondToCanceledRequest(request) {
		return false
	}
	switch request.kind {
	case runtimeCurrent:
		state, err := r.authority.Current()
		return r.completeRequest(request, runtimeResponse{state: state, err: err})
	case runtimeState:
		return r.completeRequest(request, runtimeResponse{runtimeState: r.state})
	case runtimeApply:
		return r.handleApplyRequest(request)
	case runtimeWriteFailed:
		return r.completeRequest(request, runtimeResponse{err: request.operationErr})
	case runtimeResize:
		return r.completeRequest(request, runtimeResponse{err: r.resizePTY(request.ctx, request.ptyID, request.size)})
	case runtimeSubscribe:
		return r.handleSubscribeRequest(request)
	case runtimeUnsubscribe:
		r.closeSubscription(request.subscriber)
		return r.completeRequest(request, runtimeResponse{})
	case runtimeClose:
		return r.handleCloseRequest(request)
	default:
		err := ports.NewRuntimeError(ports.RuntimeInvariant, errors.New("unknown runtime request"))
		return r.completeRequest(request, runtimeResponse{err: err})
	}
}

func (r *SessionRuntime) respondToCanceledRequest(request runtimeRequest) bool {
	select {
	case <-request.ctx.Done():
		if request.kind != runtimeSubscribe {
			request.response <- runtimeResponse{err: request.ctx.Err()}
		}
		return true
	default:
		return false
	}
}

func (r *SessionRuntime) handleApplyRequest(request runtimeRequest) bool {
	state, err := r.authority.Apply(request.command)
	response := runtimeResponse{state: state, err: err}
	if response.err != nil {
		return r.completeRequest(request, response)
	}
	response.err = r.prunePendingReconcile(response.state.Snapshot)
	if response.err == nil {
		response.err = r.publishSnapshot(response.state)
	}
	if response.err == nil {
		r.refreshHealth()
	}
	if r.completeRequest(request, response) {
		return true
	}
	r.kickOutbox()
	return false
}

func (r *SessionRuntime) handleSubscribeRequest(request runtimeRequest) bool {
	subscription, err := r.newSubscription(request.ctx)
	response := runtimeResponse{err: err}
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
	if response.err == nil || !isFatalRuntimeError(response.err) {
		return false
	}
	r.shutdown(fatalRuntimeError(response.err))
	return true
}

func (r *SessionRuntime) handleCloseRequest(request runtimeRequest) bool {
	request.response <- runtimeResponse{}
	r.shutdown(nil)
	return true
}

func (r *SessionRuntime) completeRequest(request runtimeRequest, response runtimeResponse) bool {
	request.response <- response
	if response.err == nil || !isFatalRuntimeError(response.err) {
		return false
	}
	r.shutdown(fatalRuntimeError(response.err))
	return true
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
