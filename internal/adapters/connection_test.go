package adapters

import (
	"context"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/bnema/nefertty/internal/adapters/sessionproto"
	"github.com/bnema/nefertty/internal/ports"
)

func TestSessionConnectionValidatesHandshake(t *testing.T) {
	tests := []struct {
		name     string
		hello    *sessionproto.Hello
		wantCaps []sessionproto.Capability
		wantErr  ports.RuntimeErrorCode
	}{
		{
			name: "exact version negotiates known capabilities",
			hello: &sessionproto.Hello{
				ProtocolMajor: protocolMajor,
				ProtocolMinor: protocolMinor,
				ClientNonce:   []byte("client"),
				Capabilities: []sessionproto.Capability{
					sessionproto.Capability_SESSION_COMMANDS,
					sessionproto.Capability_PTY_IO,
					sessionproto.Capability_RAW_REPLAY,
					sessionproto.Capability_RUNTIME_ERRORS,
				},
			},
			wantCaps: serverCapabilities(),
		},
		{
			name: "future minor negotiates intersection",
			hello: &sessionproto.Hello{
				ProtocolMajor: protocolMajor,
				ProtocolMinor: protocolMinor + 1,
				ClientNonce:   []byte("client"),
				Capabilities:  []sessionproto.Capability{sessionproto.Capability_PTY_IO},
			},
			wantCaps: []sessionproto.Capability{sessionproto.Capability_PTY_IO},
		},
		{
			name: "wrong major is rejected",
			hello: &sessionproto.Hello{
				ProtocolMajor: protocolMajor + 1,
				ClientNonce:   []byte("client"),
			},
			wantErr: ports.ProtocolViolation,
		},
		{
			name: "empty nonce is rejected",
			hello: &sessionproto.Hello{
				ProtocolMajor: protocolMajor,
			},
			wantErr: ports.ProtocolViolation,
		},
		{
			name: "unknown future capability is ignored",
			hello: &sessionproto.Hello{
				ProtocolMajor: protocolMajor,
				ProtocolMinor: protocolMinor + 1,
				ClientNonce:   []byte("client"),
				Capabilities: []sessionproto.Capability{
					sessionproto.Capability(999),
					sessionproto.Capability_PTY_IO,
				},
			},
			wantCaps: []sessionproto.Capability{sessionproto.Capability_PTY_IO},
		},
		{
			name: "duplicate capability is rejected",
			hello: &sessionproto.Hello{
				ProtocolMajor: protocolMajor,
				ClientNonce:   []byte("client"),
				Capabilities: []sessionproto.Capability{
					sessionproto.Capability_PTY_IO,
					sessionproto.Capability_PTY_IO,
				},
			},
			wantErr: ports.ProtocolViolation,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := validateHello(tt.hello)
			if ports.RuntimeCodeOf(err) != tt.wantErr {
				t.Fatalf("validateHello() error code = %v, want %v (err=%v)", ports.RuntimeCodeOf(err), tt.wantErr, err)
			}
			if len(got) != len(tt.wantCaps) {
				t.Fatalf("capabilities = %v, want %v", got, tt.wantCaps)
			}
			for index := range got {
				if got[index] != tt.wantCaps[index] {
					t.Fatalf("capabilities = %v, want %v", got, tt.wantCaps)
				}
			}
		})
	}
}

func TestClientReplayProjectionReclaimsExitedPTYs(t *testing.T) {
	tests := []struct {
		name string
		run  func(*testing.T)
	}{
		{name: "exited replay does not consume PTY capacity", run: func(t *testing.T) {
			projection := newClientReplayProjection(clientReplayLimits{ptyBytes: 2, globalBytes: 2, maxPTYs: 1, maxChunks: 1})
			if err := projection.Append(&sessionproto.PTYOutput{PtyId: 1, Data: []byte("x")}); err != nil {
				t.Fatalf("Append(first PTY) error = %v", err)
			}
			projection.Delete(1)
			if err := projection.Append(&sessionproto.PTYOutput{PtyId: 2, Data: []byte("x")}); err != nil {
				t.Fatalf("Append(replacement PTY) error = %v", err)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { tt.run(t) })
	}
}

func TestRequestIDsAreStrictlyIncreasingForConnectionLifetime(t *testing.T) {
	tests := []struct {
		name       string
		helloID    uint64
		requestIDs []uint64
		wantError  bool
	}{
		{name: "accepts increasing ids through maximum", helloID: 1, requestIDs: []uint64{2, 9, ^uint64(0)}},
		{name: "rejects duplicate", helloID: 1, requestIDs: []uint64{2, 2}, wantError: true},
		{name: "rejects reordered id", helloID: 1, requestIDs: []uint64{3, 2}, wantError: true},
		{name: "rejects zero", helloID: 1, requestIDs: []uint64{0}, wantError: true},
		{name: "maximum hello exhausts id space", helloID: ^uint64(0), requestIDs: []uint64{^uint64(0)}, wantError: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sequence, err := newRequestIDSequence(tt.helloID)
			if err != nil {
				t.Fatalf("newRequestIDSequence() error = %v", err)
			}
			for _, requestID := range tt.requestIDs {
				err = sequence.Accept(requestID)
				if err != nil {
					break
				}
			}
			if (err != nil) != tt.wantError {
				t.Fatalf("request id sequence error = %v, wantError %v", err, tt.wantError)
			}
			if err != nil && ports.RuntimeCodeOf(err) != ports.ProtocolViolation {
				t.Fatalf("request id sequence code = %v, want %v", ports.RuntimeCodeOf(err), ports.ProtocolViolation)
			}
		})
	}
}

func TestLiveQueueBoundsBackingStorageWhileNonempty(t *testing.T) {
	tests := []struct {
		name       string
		maxCount   int
		maxBytes   int
		iterations int
	}{
		{
			name:       "alternating pops and pushes retain bounded storage",
			maxCount:   ports.MaxClientMessages,
			maxBytes:   ports.MaxClientPayload,
			iterations: ports.MaxClientMessages * 32,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			queue := newLiveQueue(tt.maxCount, tt.maxBytes)
			message := func(sequence uint64) []byte {
				frame := make([]byte, 8)
				binary.BigEndian.PutUint64(frame, sequence)
				return frame
			}
			if err := queue.PushBatch([][]byte{message(0), message(1)}); err != nil {
				t.Fatalf("PushBatch(initial) error = %v", err)
			}

			for sequence := 0; sequence < tt.iterations; sequence++ {
				got, err := queue.Pop(context.Background())
				if err != nil {
					t.Fatalf("Pop(%d) error = %v", sequence, err)
				}
				if gotSequence := binary.BigEndian.Uint64(got); gotSequence != uint64(sequence) {
					t.Fatalf("Pop(%d) sequence = %d, want %d", sequence, gotSequence, sequence)
				}
				queue.mu.Lock()
				remainingCount := len(queue.messages) - queue.head
				remainingBytes := queue.bytes
				queue.mu.Unlock()
				if remainingCount != 1 || remainingBytes != 8 {
					t.Fatalf("iteration %d remaining count/bytes = %d/%d, want 1/8", sequence, remainingCount, remainingBytes)
				}

				if err := queue.PushBatch([][]byte{message(uint64(sequence + 2))}); err != nil {
					t.Fatalf("PushBatch(%d) error = %v", sequence, err)
				}

				queue.mu.Lock()
				queuedCount := len(queue.messages) - queue.head
				queuedBytes := queue.bytes
				backingLength := len(queue.messages)
				backingCapacity := cap(queue.messages)
				queue.mu.Unlock()
				if queuedCount != 2 || queuedCount > tt.maxCount {
					t.Fatalf("iteration %d queued count = %d, want 2 and <= %d", sequence, queuedCount, tt.maxCount)
				}
				if queuedBytes != 16 || queuedBytes > tt.maxBytes {
					t.Fatalf("iteration %d queued bytes = %d, want 16 and <= %d", sequence, queuedBytes, tt.maxBytes)
				}
				if backingLength > tt.maxCount || backingCapacity > tt.maxCount {
					t.Fatalf("iteration %d backing storage len/cap = %d/%d, want both <= %d", sequence, backingLength, backingCapacity, tt.maxCount)
				}
			}
		})
	}
}

func TestLiveQueueAdmitsBatchesAtomically(t *testing.T) {
	tests := []struct {
		name         string
		maxCount     int
		maxBytes     int
		first        [][]byte
		second       [][]byte
		wantErr      ports.RuntimeErrorCode
		wantMessages []string
	}{
		{
			name:         "batch under both limits is ordered",
			maxCount:     3,
			maxBytes:     6,
			first:        [][]byte{[]byte("a"), []byte("bb")},
			second:       [][]byte{[]byte("ccc")},
			wantMessages: []string{"a", "bb", "ccc"},
		},
		{
			name:         "message overflow rejects whole batch",
			maxCount:     2,
			maxBytes:     10,
			first:        [][]byte{[]byte("a")},
			second:       [][]byte{[]byte("b"), []byte("c")},
			wantErr:      ports.ClientBusy,
			wantMessages: []string{"a"},
		},
		{
			name:         "payload overflow rejects whole batch",
			maxCount:     4,
			maxBytes:     3,
			first:        [][]byte{[]byte("a")},
			second:       [][]byte{[]byte("bb"), []byte("c")},
			wantErr:      ports.ClientBusy,
			wantMessages: []string{"a"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			queue := newLiveQueue(tt.maxCount, tt.maxBytes)
			if err := queue.PushBatch(tt.first); err != nil {
				t.Fatalf("PushBatch(first) error = %v", err)
			}
			err := queue.PushBatch(tt.second)
			if ports.RuntimeCodeOf(err) != tt.wantErr {
				t.Fatalf("PushBatch(second) code = %v, want %v (err=%v)", ports.RuntimeCodeOf(err), tt.wantErr, err)
			}
			for _, want := range tt.wantMessages {
				message, err := queue.Pop(context.Background())
				if err != nil {
					t.Fatalf("Pop() error = %v", err)
				}
				if string(message) != want {
					t.Fatalf("Pop() = %q, want %q", message, want)
				}
			}
			queue.Close(nil)
			_, err = queue.Pop(context.Background())
			if !errors.Is(err, errLiveQueueClosed) {
				t.Fatalf("queue retained an unexpected message: %v", err)
			}
		})
	}
}
