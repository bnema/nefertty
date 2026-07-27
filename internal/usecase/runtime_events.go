package usecase

import (
	"errors"
	"fmt"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
)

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
