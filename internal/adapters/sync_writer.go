package adapters

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"time"

	"github.com/bnema/nefertty/internal/adapters/sessionproto"
	"github.com/bnema/nefertty/internal/ports"
)

var errInvalidSessionEvent = errors.New("invalid session event")

func writeSessionBaseline(
	ctx context.Context,
	writer io.Writer,
	state ports.PersistedState,
	baseline ports.PTYBaseline,
	barrier uint64,
	capabilities []sessionproto.Capability,
) error {
	if writer == nil || baseline == nil || state.Snapshot == nil {
		return ports.NewRuntimeError(ports.RuntimeInvariant, errInvalidSessionEvent)
	}
	snapshot, err := snapshotFrames(state.Snapshot)
	if err != nil {
		return err
	}
	for _, envelope := range snapshot {
		if err := writeProtocolEnvelope(ctx, writer, envelope); err != nil {
			return err
		}
	}

	if hasCapability(capabilities, sessionproto.Capability_PTY_IO) {
		if err := writeBaselineStatuses(ctx, writer, baseline.Statuses()); err != nil {
			return err
		}
	}
	if hasCapability(capabilities, sessionproto.Capability_RAW_REPLAY) {
		if err := writeBaselineReplays(ctx, writer, baseline.Replays()); err != nil {
			return err
		}
	}
	return writeProtocolEnvelope(ctx, writer, &sessionproto.ServerEnvelope{
		Body: &sessionproto.ServerEnvelope_SyncComplete{SyncComplete: &sessionproto.SyncComplete{EventSequence: barrier}},
	})
}

func writeBaselineStatuses(ctx context.Context, writer io.Writer, statuses []ports.PTYStatus) error {
	sort.Slice(statuses, func(first, second int) bool { return statuses[first].PTYID < statuses[second].PTYID })
	var previousPTYID uint64
	for _, status := range statuses {
		if !status.LeafID.Valid() || !status.PTYID.Valid() || !status.Size.Valid() || status.PID <= 0 || status.PGID <= 0 || uint64(status.PTYID) == previousPTYID {
			return ports.NewRuntimeError(ports.RuntimeInvariant, errInvalidSessionEvent)
		}
		previousPTYID = uint64(status.PTYID)
		envelope := &sessionproto.ServerEnvelope{Body: &sessionproto.ServerEnvelope_PtyStatus{PtyStatus: &sessionproto.PTYStatus{
			LeafId: uint64(status.LeafID), PtyId: uint64(status.PTYID), Pid: int64(status.PID), Pgid: int64(status.PGID),
			Rows: uint32(status.Size.Rows), Cols: uint32(status.Size.Cols),
		}}}
		if err := writeProtocolEnvelope(ctx, writer, envelope); err != nil {
			return err
		}
	}
	return nil
}

func writeBaselineReplays(ctx context.Context, writer io.Writer, replays []ports.PTYReplay) error {
	sort.Slice(replays, func(first, second int) bool { return replays[first].PTYID < replays[second].PTYID })
	var replayBytes, previousPTYID uint64
	for _, replay := range replays {
		span := replay.NextOffset - replay.FirstOffset
		if !validBaselineReplay(replay, previousPTYID, replayBytes, span) {
			return ports.NewRuntimeError(ports.RuntimeInvariant, errInvalidSessionEvent)
		}
		previousPTYID = uint64(replay.PTYID)
		replayBytes += span
		if err := writeBaselineReplay(ctx, writer, replay); err != nil {
			return err
		}
	}
	return nil
}

func validBaselineReplay(replay ports.PTYReplay, previousPTYID, replayBytes, span uint64) bool {
	return replay.PTYID.Valid() && uint64(replay.PTYID) != previousPTYID && replay.FirstOffset <= replay.NextOffset &&
		span <= ports.MaxReplayPTYBytes && replayBytes <= ports.MaxReplayPinnedBytes-span
}

func writeBaselineReplay(ctx context.Context, writer io.Writer, replay ports.PTYReplay) error {
	begin := &sessionproto.ServerEnvelope{Body: &sessionproto.ServerEnvelope_ReplayBegin{ReplayBegin: &sessionproto.ReplayBegin{
		PtyId: uint64(replay.PTYID), FirstOffset: replay.FirstOffset, NextOffset: replay.NextOffset, Truncated: replay.Truncated,
	}}}
	if err := writeProtocolEnvelope(ctx, writer, begin); err != nil {
		return err
	}
	lastOffset, err := writeBaselineReplayChunks(ctx, writer, replay)
	if err != nil {
		return err
	}
	if lastOffset != replay.NextOffset {
		return ports.NewRuntimeError(ports.RuntimeInvariant, errInvalidSessionEvent)
	}
	end := &sessionproto.ServerEnvelope{Body: &sessionproto.ServerEnvelope_ReplayEnd{ReplayEnd: &sessionproto.ReplayEnd{PtyId: uint64(replay.PTYID)}}}
	return writeProtocolEnvelope(ctx, writer, end)
}

func writeBaselineReplayChunks(ctx context.Context, writer io.Writer, replay ports.PTYReplay) (uint64, error) {
	lastOffset := replay.FirstOffset
	for _, chunk := range replay.Chunks {
		if len(chunk.Data) == 0 || len(chunk.Data) > ports.MaxPTYChunkBytes || chunk.Offset != lastOffset ||
			chunk.Offset > replay.NextOffset || uint64(len(chunk.Data)) > replay.NextOffset-chunk.Offset {
			return 0, ports.NewRuntimeError(ports.RuntimeInvariant, errInvalidSessionEvent)
		}
		output := &sessionproto.ServerEnvelope{Body: &sessionproto.ServerEnvelope_PtyOutput{PtyOutput: &sessionproto.PTYOutput{
			PtyId: uint64(replay.PTYID), Offset: chunk.Offset, Data: chunk.Data,
		}}}
		if err := writeProtocolEnvelope(ctx, writer, output); err != nil {
			return 0, err
		}
		lastOffset += uint64(len(chunk.Data))
	}
	return lastOffset, nil
}

func writeProtocolEnvelope(ctx context.Context, writer io.Writer, envelope *sessionproto.ServerEnvelope) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return sessionproto.Write(writer, envelope)
}

type liveEventSequence struct{ last uint64 }

func newLiveEventSequence(barrier uint64) *liveEventSequence {
	return &liveEventSequence{last: barrier}
}

func (s *liveEventSequence) Accept(sequence uint64) error {
	if s == nil || sequence == 0 || sequence <= s.last {
		return ports.NewRuntimeError(ports.RuntimeInvariant, errInvalidSessionEvent)
	}
	s.last = sequence
	return nil
}

func sessionEventFrames(event ports.SessionEvent, capabilities []sessionproto.Capability) ([]*sessionproto.ServerEnvelope, error) {
	if event.Sequence == 0 {
		return nil, ports.NewRuntimeError(ports.RuntimeInvariant, errInvalidSessionEvent)
	}
	var frames []*sessionproto.ServerEnvelope
	switch event.Kind {
	case ports.SessionEventSnapshotChanged:
		if event.State.Snapshot == nil {
			return nil, ports.NewRuntimeError(ports.RuntimeInvariant, errInvalidSessionEvent)
		}
		var err error
		frames, err = snapshotFrames(event.State.Snapshot)
		if err != nil {
			return nil, err
		}
	case ports.SessionEventPTYOutput:
		if !hasCapability(capabilities, sessionproto.Capability_PTY_IO) {
			return nil, nil
		}
		if !event.Output.PTYID.Valid() || len(event.Output.Data) == 0 || len(event.Output.Data) > ports.MaxPTYChunkBytes ||
			event.Output.Offset+uint64(len(event.Output.Data)) < event.Output.Offset {
			return nil, ports.NewRuntimeError(ports.RuntimeInvariant, errInvalidSessionEvent)
		}
		frames = []*sessionproto.ServerEnvelope{{Body: &sessionproto.ServerEnvelope_PtyOutput{PtyOutput: &sessionproto.PTYOutput{
			PtyId: uint64(event.Output.PTYID), Offset: event.Output.Offset, Data: event.Output.Data,
		}}}}
	case ports.SessionEventPTYExited:
		if !hasCapability(capabilities, sessionproto.Capability_PTY_IO) {
			return nil, nil
		}
		if !event.Exit.LeafID.Valid() || !event.Exit.PTYID.Valid() {
			return nil, ports.NewRuntimeError(ports.RuntimeInvariant, errInvalidSessionEvent)
		}
		frames = []*sessionproto.ServerEnvelope{{Body: &sessionproto.ServerEnvelope_PtyExited{PtyExited: &sessionproto.PTYExited{
			LeafId: uint64(event.Exit.LeafID), PtyId: uint64(event.Exit.PTYID), ExitCode: int64(event.Exit.ExitCode), Signaled: event.Exit.Signaled,
		}}}}
	case ports.SessionEventRuntimeDegraded, ports.SessionEventRuntimeReady:
		if !hasCapability(capabilities, sessionproto.Capability_RUNTIME_ERRORS) {
			return nil, nil
		}
		state, err := runtimeStateToProto(event.Runtime)
		if err != nil {
			return nil, err
		}
		code, err := runtimeCodeToProto(event.ErrCode)
		if err != nil {
			return nil, err
		}
		frames = []*sessionproto.ServerEnvelope{{Body: &sessionproto.ServerEnvelope_RuntimeState{RuntimeState: &sessionproto.RuntimeState{
			State: state, ErrorCode: code, RetryAfterMillis: durationMillis(event.RetryAfter), PersistenceErrorCode: string(event.PersistenceErrCode),
		}}}}
	default:
		return nil, ports.NewRuntimeError(ports.RuntimeInvariant, errInvalidSessionEvent)
	}
	for _, frame := range frames {
		frame.EventSequence = event.Sequence
	}
	return frames, nil
}

func runtimeStateToProto(state ports.RuntimeState) (sessionproto.RuntimeStateValue, error) {
	switch state {
	case ports.RuntimeReady:
		return sessionproto.RuntimeStateValue_RUNTIME_READY, nil
	case ports.RuntimeDegraded:
		return sessionproto.RuntimeStateValue_RUNTIME_DEGRADED, nil
	case ports.RuntimeStateRecoveryRequired:
		return sessionproto.RuntimeStateValue_RUNTIME_RECOVERY_REQUIRED_STATE, nil
	default:
		return 0, ports.NewRuntimeError(ports.RuntimeInvariant, errInvalidSessionEvent)
	}
}

func runtimeCodeToProto(code ports.RuntimeErrorCode) (sessionproto.RuntimeErrorCode, error) {
	switch code {
	case 0:
		return sessionproto.RuntimeErrorCode_RUNTIME_ERROR_CODE_UNSPECIFIED, nil
	case ports.PTYUnavailable:
		return sessionproto.RuntimeErrorCode_PTY_UNAVAILABLE, nil
	case ports.PTYNotFound:
		return sessionproto.RuntimeErrorCode_PTY_NOT_FOUND, nil
	case ports.RuntimeInvariant:
		return sessionproto.RuntimeErrorCode_RUNTIME_INVARIANT, nil
	case ports.RuntimeOverflow:
		return sessionproto.RuntimeErrorCode_RUNTIME_OVERFLOW, nil
	case ports.RuntimeRecoveryRequired:
		return sessionproto.RuntimeErrorCode_RUNTIME_RECOVERY_REQUIRED, nil
	case ports.ProtocolViolation:
		return sessionproto.RuntimeErrorCode_PROTOCOL_VIOLATION, nil
	case ports.ClientBusy:
		return sessionproto.RuntimeErrorCode_CLIENT_BUSY, nil
	default:
		return 0, ports.NewRuntimeError(ports.RuntimeInvariant, fmt.Errorf("%w: runtime error code", errInvalidSessionEvent))
	}
}

func durationMillis(duration time.Duration) uint64 {
	if duration <= 0 {
		return 0
	}
	return uint64(duration / time.Millisecond)
}
