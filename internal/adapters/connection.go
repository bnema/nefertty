package adapters

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/bnema/nefertty/internal/adapters/sessionproto"
	"github.com/bnema/nefertty/internal/ports"
)

const (
	protocolMajor          = 1
	protocolMinor          = 0
	maxHandshakeNonceBytes = 64
	maxHandshakeCaps       = 16
)

var (
	errInvalidHello             = errors.New("invalid protocol hello")
	errInvalidRequestIDSequence = errors.New("protocol request ids must strictly increase")
	errLiveQueueClosed          = errors.New("live protocol queue closed")
	errLiveQueueFull            = errors.New("live protocol queue limit exceeded")
)

func serverCapabilities() []sessionproto.Capability {
	return []sessionproto.Capability{
		sessionproto.Capability_SESSION_COMMANDS,
		sessionproto.Capability_PTY_IO,
		sessionproto.Capability_RAW_REPLAY,
		sessionproto.Capability_RUNTIME_ERRORS,
	}
}

func validateHello(hello *sessionproto.Hello) ([]sessionproto.Capability, error) {
	if hello == nil || hello.ProtocolMajor != protocolMajor || len(hello.ClientNonce) == 0 ||
		len(hello.ClientNonce) > maxHandshakeNonceBytes || len(hello.Capabilities) > maxHandshakeCaps {
		return nil, ports.NewRuntimeError(ports.ProtocolViolation, errInvalidHello)
	}
	supported := serverCapabilities()
	requested := make(map[sessionproto.Capability]struct{}, len(hello.Capabilities))
	negotiated := make([]sessionproto.Capability, 0, len(supported))
	for _, capability := range hello.Capabilities {
		if _, duplicate := requested[capability]; duplicate {
			return nil, ports.NewRuntimeError(ports.ProtocolViolation, fmt.Errorf("%w: duplicate capability", errInvalidHello))
		}
		requested[capability] = struct{}{}
	}
	for _, capability := range supported {
		if _, exists := requested[capability]; exists {
			negotiated = append(negotiated, capability)
		}
	}
	return negotiated, nil
}

// requestIDSequence is an exact, constant-space duplicate/reordering check.
// After nonzero Hello, every request ID must strictly increase; reaching the
// uint64 maximum therefore exhausts the connection's request-ID space.
// It is not safe for concurrent use: one reader goroutine per connection may
// call Accept.
type requestIDSequence struct {
	last uint64
}

func newRequestIDSequence(helloID uint64) (*requestIDSequence, error) {
	if helloID == 0 {
		return nil, ports.NewRuntimeError(ports.ProtocolViolation, errInvalidRequestIDSequence)
	}
	return &requestIDSequence{last: helloID}, nil
}

func (s *requestIDSequence) Accept(requestID uint64) error {
	if s == nil || requestID == 0 || requestID <= s.last {
		return ports.NewRuntimeError(ports.ProtocolViolation, errInvalidRequestIDSequence)
	}
	s.last = requestID
	return nil
}

func hasCapability(capabilities []sessionproto.Capability, wanted sessionproto.Capability) bool {
	for _, capability := range capabilities {
		if capability == wanted {
			return true
		}
	}
	return false
}

type liveQueue struct {
	mu          sync.Mutex
	messages    [][]byte
	head        int
	bytes       int
	maxMessages int
	maxBytes    int
	closed      bool
	closeErr    error
	changed     chan struct{}
}

func newLiveQueue(maxMessages, maxBytes int) *liveQueue {
	return &liveQueue{
		messages:    make([][]byte, 0, maxMessages),
		maxMessages: maxMessages,
		maxBytes:    maxBytes,
		changed:     make(chan struct{}, 1),
	}
}

func (q *liveQueue) PushBatch(messages [][]byte) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return q.closedError()
	}
	batchBytes := 0
	for _, message := range messages {
		if len(message) == 0 || batchBytes > q.maxBytes-len(message) {
			return ports.NewRuntimeError(ports.ClientBusy, errLiveQueueFull)
		}
		batchBytes += len(message)
	}
	if len(messages) > q.maxMessages-(len(q.messages)-q.head) || batchBytes > q.maxBytes-q.bytes {
		return ports.NewRuntimeError(ports.ClientBusy, errLiveQueueFull)
	}
	if q.head > 0 && len(q.messages)+len(messages) > q.maxMessages {
		queued := copy(q.messages, q.messages[q.head:])
		clear(q.messages[queued:])
		q.messages = q.messages[:queued]
		q.head = 0
	}
	for _, message := range messages {
		q.messages = append(q.messages, append([]byte(nil), message...))
	}
	q.bytes += batchBytes
	q.notify()
	return nil
}

func (q *liveQueue) Pop(ctx context.Context) ([]byte, error) {
	for {
		q.mu.Lock()
		if q.head < len(q.messages) {
			message := q.messages[q.head]
			q.messages[q.head] = nil
			q.head++
			if q.head == len(q.messages) {
				q.messages = q.messages[:0]
				q.head = 0
			}
			q.bytes -= len(message)
			q.mu.Unlock()
			return message, nil
		}
		if q.closed {
			err := q.closedError()
			q.mu.Unlock()
			return nil, err
		}
		changed := q.changed
		q.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-changed:
		}
	}
}

func (q *liveQueue) Close(cause error) {
	q.mu.Lock()
	if !q.closed {
		q.closed = true
		q.closeErr = cause
		q.notify()
	}
	q.mu.Unlock()
}

func (q *liveQueue) closedError() error {
	if q.closeErr != nil {
		return errors.Join(errLiveQueueClosed, q.closeErr)
	}
	return errLiveQueueClosed
}

func (q *liveQueue) notify() {
	select {
	case q.changed <- struct{}{}:
	default:
	}
}
