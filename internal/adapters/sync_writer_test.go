package adapters

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	"github.com/bnema/nefertty/internal/adapters/sessionproto"
	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
	portsmocks "github.com/bnema/nefertty/internal/ports/mocks"
)

func TestSyncWriterStreamsLargeBaselineOutsideLiveQueue(t *testing.T) {
	tests := []struct {
		name        string
		replayBytes int
	}{
		{name: "baseline larger than live payload budget", replayBytes: ports.MaxClientPayload + 64<<10},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			snapshot, err := domain.NewSnapshot(7, nil)
			if err != nil {
				t.Fatal(err)
			}
			const replayCount = 5
			replays := make([]ports.PTYReplay, 0, replayCount)
			remainingTotal := tt.replayBytes
			for replayIndex := 0; replayIndex < replayCount; replayIndex++ {
				replayBytes := remainingTotal / (replayCount - replayIndex)
				remainingTotal -= replayBytes
				chunks := make([]ports.ReplayChunk, 0, replayBytes/ports.MaxPTYChunkBytes+1)
				for offset := 0; offset < replayBytes; offset += ports.MaxPTYChunkBytes {
					size := ports.MaxPTYChunkBytes
					if remaining := replayBytes - offset; remaining < size {
						size = remaining
					}
					chunks = append(chunks, ports.ReplayChunk{Offset: uint64(offset), Data: bytes.Repeat([]byte{'x'}, size)})
				}
				replays = append(replays, ports.PTYReplay{PTYID: domain.ObjectID(replayIndex + 1), NextOffset: uint64(replayBytes), Chunks: chunks})
			}
			baseline := portsmocks.NewMockPTYBaseline(t)
			baseline.EXPECT().Statuses().Return([]ports.PTYStatus{{
				LeafID: 1,
				PTYID:  2,
				PID:    3,
				PGID:   3,
				Size:   ports.PTYSize{Rows: 24, Cols: 80},
			}}).Once()
			baseline.EXPECT().Replays().Return(replays).Once()

			queue := newLiveQueue(ports.MaxClientMessages, ports.MaxClientPayload)
			var wire bytes.Buffer
			err = writeSessionBaseline(context.Background(), &wire, ports.PersistedState{Snapshot: snapshot}, baseline, 99, serverCapabilities())
			if err != nil {
				t.Fatalf("writeSessionBaseline() error = %v", err)
			}
			if wire.Len() <= ports.MaxClientPayload {
				t.Fatalf("wire bytes = %d, want > %d", wire.Len(), ports.MaxClientPayload)
			}
			queue.mu.Lock()
			queuedMessages, queuedBytes := len(queue.messages), queue.bytes
			queue.mu.Unlock()
			if queuedMessages != 0 || queuedBytes != 0 {
				t.Fatalf("baseline entered live queue: messages=%d bytes=%d", queuedMessages, queuedBytes)
			}
			lastReplay := replays[len(replays)-1]
			liveFrames, err := sessionEventFrames(ports.SessionEvent{
				Sequence: 100,
				Kind:     ports.SessionEventPTYOutput,
				Output:   ports.PTYOutput{PTYID: lastReplay.PTYID, Offset: lastReplay.NextOffset, Data: []byte("live")},
			}, serverCapabilities())
			if err != nil {
				t.Fatalf("sessionEventFrames(live) error = %v", err)
			}
			if err := enqueueServerEnvelopes(queue, liveFrames); err != nil {
				t.Fatalf("enqueue live event: %v", err)
			}
			liveWire, err := queue.Pop(context.Background())
			if err != nil {
				t.Fatalf("pop live event: %v", err)
			}
			if _, err := wire.Write(liveWire); err != nil {
				t.Fatalf("append live wire: %v", err)
			}

			reader := sessionproto.NewReader(bytes.NewReader(wire.Bytes()))
			var outputBytes int
			nextOffsets := make(map[uint64]uint64)
			var syncSeen bool
			var last *sessionproto.ServerEnvelope
			for {
				envelope := &sessionproto.ServerEnvelope{}
				if err := reader.Read(envelope); err != nil {
					if errors.Is(err, io.EOF) {
						break
					}
					t.Fatalf("read baseline frame: %v", err)
				}
				if complete := envelope.GetSyncComplete(); complete != nil {
					if complete.EventSequence != 99 {
						t.Fatalf("barrier = %d, want 99", complete.EventSequence)
					}
					syncSeen = true
				}
				if output := envelope.GetPtyOutput(); output != nil {
					if output.Offset != nextOffsets[output.PtyId] {
						t.Fatalf("pty %d output offset = %d, want %d", output.PtyId, output.Offset, nextOffsets[output.PtyId])
					}
					if string(output.Data) == "live" && (!syncSeen || envelope.EventSequence != 100) {
						t.Fatalf("live output preceded barrier or lost sequence: %#v", envelope)
					}
					nextOffsets[output.PtyId] += uint64(len(output.Data))
					outputBytes += len(output.Data)
				}
				last = envelope
			}
			if outputBytes != tt.replayBytes+len("live") {
				t.Fatalf("replay plus live bytes = %d, want %d", outputBytes, tt.replayBytes+len("live"))
			}
			if !syncSeen || last == nil || last.GetPtyOutput() == nil || last.EventSequence != 100 {
				t.Fatalf("last frame = %#v, want live output after SyncComplete", last)
			}
		})
	}
}

func TestSessionEventFramesPreserveSequenceAndTypedState(t *testing.T) {
	tests := []struct {
		name  string
		event ports.SessionEvent
		check func(*testing.T, []*sessionproto.ServerEnvelope)
	}{
		{
			name: "pty output",
			event: ports.SessionEvent{
				Sequence: 12,
				Kind:     ports.SessionEventPTYOutput,
				Output:   ports.PTYOutput{PTYID: 9, Offset: 4, Data: []byte("data")},
			},
			check: func(t *testing.T, frames []*sessionproto.ServerEnvelope) {
				if len(frames) != 1 || frames[0].EventSequence != 12 || string(frames[0].GetPtyOutput().Data) != "data" {
					t.Fatalf("frames = %#v", frames)
				}
			},
		},
		{
			name: "runtime degraded",
			event: ports.SessionEvent{
				Sequence:   13,
				Kind:       ports.SessionEventRuntimeDegraded,
				Runtime:    ports.RuntimeDegraded,
				ErrCode:    ports.PTYUnavailable,
				RetryAfter: ports.RetryInitial,
			},
			check: func(t *testing.T, frames []*sessionproto.ServerEnvelope) {
				state := frames[0].GetRuntimeState()
				if len(frames) != 1 || frames[0].EventSequence != 13 || state.GetState() != sessionproto.RuntimeStateValue_RUNTIME_DEGRADED || state.GetErrorCode() != sessionproto.RuntimeErrorCode_PTY_UNAVAILABLE {
					t.Fatalf("frames = %#v", frames)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			frames, err := sessionEventFrames(tt.event, serverCapabilities())
			if err != nil {
				t.Fatalf("sessionEventFrames() error = %v", err)
			}
			tt.check(t, frames)
		})
	}
}

func TestSyncWriterEnforcesNegotiatedCapabilities(t *testing.T) {
	tests := []struct {
		name         string
		capabilities []sessionproto.Capability
		wantStatus   bool
		wantReplay   bool
	}{
		{name: "core baseline omits pty and replay classes"},
		{name: "pty io includes statuses only", capabilities: []sessionproto.Capability{sessionproto.Capability_PTY_IO}, wantStatus: true},
		{name: "raw replay includes replay only", capabilities: []sessionproto.Capability{sessionproto.Capability_RAW_REPLAY}, wantReplay: true},
		{name: "pty io and raw replay include both", capabilities: []sessionproto.Capability{sessionproto.Capability_PTY_IO, sessionproto.Capability_RAW_REPLAY}, wantStatus: true, wantReplay: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			baseline := portsmocks.NewMockPTYBaseline(t)
			if tt.wantStatus {
				baseline.EXPECT().Statuses().Return([]ports.PTYStatus{{LeafID: 1, PTYID: 1, PID: 1, PGID: 1, Size: ports.PTYSize{Rows: 24, Cols: 80}}}).Once()
			}
			if tt.wantReplay {
				baseline.EXPECT().Replays().Return([]ports.PTYReplay{{PTYID: 1, FirstOffset: 0, NextOffset: 1, Chunks: []ports.ReplayChunk{{Offset: 0, Data: []byte("x")}}}}).Once()
			}
			var wire bytes.Buffer
			err := writeSessionBaseline(context.Background(), &wire, ports.PersistedState{Snapshot: emptyProtocolState(t, 1).Snapshot}, baseline, 7, tt.capabilities)
			if err != nil {
				t.Fatalf("writeSessionBaseline() error = %v", err)
			}
			reader := sessionproto.NewReader(bytes.NewReader(wire.Bytes()))
			var gotStatus, gotReplay bool
			for {
				envelope := &sessionproto.ServerEnvelope{}
				if err := reader.Read(envelope); err != nil {
					if errors.Is(err, io.EOF) {
						break
					}
					t.Fatalf("read baseline: %v", err)
				}
				gotStatus = gotStatus || envelope.GetPtyStatus() != nil
				gotReplay = gotReplay || envelope.GetReplayBegin() != nil || envelope.GetPtyOutput() != nil || envelope.GetReplayEnd() != nil
			}
			if gotStatus != tt.wantStatus || gotReplay != tt.wantReplay {
				t.Fatalf("classes status/replay = %v/%v, want %v/%v", gotStatus, gotReplay, tt.wantStatus, tt.wantReplay)
			}
		})
	}
}

func TestLiveEventSequenceRequiresDistinctEventsToAdvance(t *testing.T) {
	tests := []struct {
		name        string
		barrier     uint64
		sequences   []uint64
		wantErrorAt int
	}{
		{name: "events advance after barrier", barrier: 4, sequences: []uint64{5, 6}, wantErrorAt: -1},
		{name: "event cannot repeat barrier", barrier: 4, sequences: []uint64{4}, wantErrorAt: 0},
		{name: "distinct event cannot repeat", barrier: 4, sequences: []uint64{5, 5}, wantErrorAt: 1},
		{name: "distinct event cannot regress", barrier: 4, sequences: []uint64{6, 5}, wantErrorAt: 1},
		{name: "zero event is rejected", sequences: []uint64{0}, wantErrorAt: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sequence := newLiveEventSequence(tt.barrier)
			gotErrorAt := -1
			for index, value := range tt.sequences {
				if err := sequence.Accept(value); err != nil {
					gotErrorAt = index
					break
				}
			}
			if gotErrorAt != tt.wantErrorAt {
				t.Fatalf("error index = %d, want %d", gotErrorAt, tt.wantErrorAt)
			}
		})
	}
}

func TestSessionEventFramesEnforceNegotiatedCapabilities(t *testing.T) {
	snapshot := emptyProtocolState(t, 1)
	tests := []struct {
		name         string
		event        ports.SessionEvent
		capabilities []sessionproto.Capability
		wantFrames   bool
	}{
		{name: "snapshot is core", event: ports.SessionEvent{Sequence: 1, Kind: ports.SessionEventSnapshotChanged, State: snapshot}, wantFrames: true},
		{name: "pty output omitted without pty io", event: ports.SessionEvent{Sequence: 1, Kind: ports.SessionEventPTYOutput, Output: ports.PTYOutput{PTYID: 1, Data: []byte("x")}}},
		{name: "pty output included with pty io", event: ports.SessionEvent{Sequence: 1, Kind: ports.SessionEventPTYOutput, Output: ports.PTYOutput{PTYID: 1, Data: []byte("x")}}, capabilities: []sessionproto.Capability{sessionproto.Capability_PTY_IO}, wantFrames: true},
		{name: "pty exit omitted without pty io", event: ports.SessionEvent{Sequence: 1, Kind: ports.SessionEventPTYExited, Exit: ports.PTYExit{LeafID: 1, PTYID: 1}}},
		{name: "pty exit included with pty io", event: ports.SessionEvent{Sequence: 1, Kind: ports.SessionEventPTYExited, Exit: ports.PTYExit{LeafID: 1, PTYID: 1}}, capabilities: []sessionproto.Capability{sessionproto.Capability_PTY_IO}, wantFrames: true},
		{name: "runtime degraded omitted without runtime errors", event: ports.SessionEvent{Sequence: 1, Kind: ports.SessionEventRuntimeDegraded, Runtime: ports.RuntimeDegraded, ErrCode: ports.PTYUnavailable}},
		{name: "runtime degraded included with runtime errors", event: ports.SessionEvent{Sequence: 1, Kind: ports.SessionEventRuntimeDegraded, Runtime: ports.RuntimeDegraded, ErrCode: ports.PTYUnavailable}, capabilities: []sessionproto.Capability{sessionproto.Capability_RUNTIME_ERRORS}, wantFrames: true},
		{name: "runtime ready omitted without runtime errors", event: ports.SessionEvent{Sequence: 1, Kind: ports.SessionEventRuntimeReady, Runtime: ports.RuntimeReady}},
		{name: "runtime ready included with runtime errors", event: ports.SessionEvent{Sequence: 1, Kind: ports.SessionEventRuntimeReady, Runtime: ports.RuntimeReady}, capabilities: []sessionproto.Capability{sessionproto.Capability_RUNTIME_ERRORS}, wantFrames: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			frames, err := sessionEventFrames(tt.event, tt.capabilities)
			if err != nil {
				t.Fatalf("sessionEventFrames() error = %v", err)
			}
			if got := len(frames) != 0; got != tt.wantFrames {
				t.Fatalf("frames present = %v, want %v (frames=%#v)", got, tt.wantFrames, frames)
			}
		})
	}
}
