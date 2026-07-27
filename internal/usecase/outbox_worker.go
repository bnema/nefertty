package usecase

import (
	"context"
	"errors"
	"fmt"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
)

type intentAction uint8

const (
	actionEnsure intentAction = iota + 1
	actionSkipSuperseded
	actionTerminate
	actionInvariantFailure
)

func classifyIntent(snapshot *domain.Snapshot, intent domain.PTYIntent) (intentAction, error) {
	desired, err := desiredPTYs(snapshot)
	if err != nil {
		return actionInvariantFailure, err
	}
	owners := make(map[domain.ObjectID]domain.ObjectID, len(desired))
	for _, item := range desired {
		owners[item.PTYID] = item.LeafID
	}
	switch intent := intent.(type) {
	case domain.SpawnPTY:
		owner, canonical := owners[intent.PTYID]
		if !canonical {
			return actionSkipSuperseded, nil
		}
		if owner != intent.LeafID {
			return actionInvariantFailure, ports.NewRuntimeError(ports.RuntimeInvariant, fmt.Errorf("spawn pty %d belongs to leaf %d, not %d", intent.PTYID, owner, intent.LeafID))
		}
		return actionEnsure, nil
	case domain.TerminatePTY:
		if owner, canonical := owners[intent.PTYID]; canonical {
			return actionInvariantFailure, ports.NewRuntimeError(ports.RuntimeInvariant, fmt.Errorf("terminate pty %d is canonical for leaf %d", intent.PTYID, owner))
		}
		return actionTerminate, nil
	default:
		return actionInvariantFailure, ports.NewRuntimeError(ports.RuntimeInvariant, errors.New("unknown pty intent"))
	}
}

func (r *SessionRuntime) kickOutbox() {
	select {
	case r.outboxWake <- struct{}{}:
	default:
	}
}

func (r *SessionRuntime) processOutboxHead(ctx context.Context) error {
	if r.outboxRetry.timer != nil {
		return nil
	}
	intent, present, err := r.authority.Head()
	if err != nil {
		return r.blockOutbox(err)
	}
	if !present {
		r.outboxHeadKnown = false
		r.outboxBlocked = false
		r.resetRetry(&r.outboxRetry)
		r.refreshHealth()
		return nil
	}
	id, err := intentID(intent)
	if err != nil {
		return err
	}
	if !r.outboxHeadKnown || r.outboxHead != id {
		r.outboxHead = id
		r.outboxHeadKnown = true
		r.resetRetry(&r.outboxRetry)
	}
	current, err := r.authority.Current()
	if err != nil {
		return r.blockOutbox(err)
	}
	action, err := classifyIntent(current.Snapshot, intent)
	if err != nil {
		return err
	}
	if err := r.executeIntent(ctx, action, intent); err != nil {
		return r.blockOutbox(err)
	}
	if err := r.authority.AckHead(id); err != nil {
		return r.blockOutbox(err)
	}
	r.outboxBlocked = false
	r.outboxHeadKnown = false
	r.resetRetry(&r.outboxRetry)
	r.refreshHealth()
	r.kickOutbox()
	return nil
}

func (r *SessionRuntime) executeIntent(ctx context.Context, action intentAction, intent domain.PTYIntent) error {
	switch action {
	case actionSkipSuperseded:
		return nil
	case actionEnsure:
		spawn, ok := intent.(domain.SpawnPTY)
		if !ok {
			return ports.NewRuntimeError(ports.RuntimeInvariant, errors.New("ensure action requires spawn intent"))
		}
		if leafID, exists := r.livePTY[spawn.PTYID]; exists {
			if leafID != spawn.LeafID {
				return ports.NewRuntimeError(ports.RuntimeInvariant, fmt.Errorf("live pty %d belongs to leaf %d, not %d", spawn.PTYID, leafID, spawn.LeafID))
			}
			return nil
		}
		size := defaultPTYSize()
		if pending, exists := r.pendingSizes[spawn.PTYID]; exists {
			size = pending
		}
		status, err := r.pty.Ensure(ctx, spawn.LeafID, spawn.PTYID, size)
		if err != nil {
			return err
		}
		if status.LeafID != spawn.LeafID || status.PTYID != spawn.PTYID {
			return ports.NewRuntimeError(ports.RuntimeInvariant, fmt.Errorf("ensure returned conflicting identity"))
		}
		r.livePTY[spawn.PTYID] = spawn.LeafID
		r.removePendingReconcile(spawn.PTYID)
		return nil
	case actionTerminate:
		terminate, ok := intent.(domain.TerminatePTY)
		if !ok {
			return ports.NewRuntimeError(ports.RuntimeInvariant, errors.New("terminate action requires terminate intent"))
		}
		if err := r.pty.Terminate(ctx, terminate.PTYID); err != nil {
			return err
		}
		delete(r.livePTY, terminate.PTYID)
		delete(r.pendingSizes, terminate.PTYID)
		return nil
	case actionInvariantFailure:
		return ports.NewRuntimeError(ports.RuntimeInvariant, errors.New("intent invariant failure"))
	default:
		return ports.NewRuntimeError(ports.RuntimeInvariant, errors.New("unknown intent action"))
	}
}

func (r *SessionRuntime) removePendingReconcile(ptyID domain.ObjectID) {
	for index, item := range r.pendingReconcile {
		if item.PTYID != ptyID {
			continue
		}
		r.pendingReconcile = append(r.pendingReconcile[:index], r.pendingReconcile[index+1:]...)
		if len(r.pendingReconcile) == 0 {
			r.resetRetry(&r.reconcileRetry)
		}
		return
	}
}

func (r *SessionRuntime) blockOutbox(err error) error {
	if ports.RuntimeCodeOf(err) == ports.ProtocolViolation {
		return ports.NewRuntimeError(ports.RuntimeInvariant, err)
	}
	if isFatalRuntimeError(err) {
		return fatalRuntimeError(err)
	}
	r.outboxBlocked = true
	r.outboxRetry.errCode = ports.RuntimeCodeOf(err)
	r.outboxRetry.persistErrCode = ports.CodeOf(err)
	r.scheduleRetry(&r.outboxRetry)
	r.refreshHealth()
	return err
}

func intentID(intent domain.PTYIntent) (domain.IntentID, error) {
	switch intent := intent.(type) {
	case domain.SpawnPTY:
		return intent.ID, nil
	case domain.TerminatePTY:
		return intent.ID, nil
	default:
		return domain.IntentID{}, ports.NewRuntimeError(ports.RuntimeInvariant, errors.New("unknown pty intent"))
	}
}
