//go:build linux

package adapters

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net"
	"sync"
	"time"

	"github.com/bnema/nefertty/internal/adapters/sessionproto"
	"github.com/bnema/nefertty/internal/ports"
)

type protocolHandshake struct {
	reader       *sessionproto.Reader
	requestID    uint64
	capabilities []sessionproto.Capability
	generation   uint64
	admitted     bool
}

func (s *ProtocolServer) handleConnection(parent context.Context, conn *net.UnixConn, releaseHandshake func()) error {
	handshake, err := s.performHandshake(conn, releaseHandshake)
	if err != nil {
		return err
	}
	if !handshake.admitted {
		return sessionproto.Write(conn, &sessionproto.ServerEnvelope{
			ResponseTo: handshake.requestID,
			Body:       &sessionproto.ServerEnvelope_Busy{Busy: &sessionproto.Busy{}},
		})
	}
	defer s.releaseClient(conn, handshake.generation)
	return s.serveAdmittedConnection(parent, conn, handshake)
}

func (s *ProtocolServer) performHandshake(conn *net.UnixConn, releaseHandshake func()) (protocolHandshake, error) {
	if err := conn.SetDeadline(time.Now().Add(s.handshakeTime)); err != nil {
		return protocolHandshake{}, err
	}
	if err := validateSessionPeer(conn); err != nil {
		return protocolHandshake{}, err
	}
	reader := sessionproto.NewReader(conn)
	first := &sessionproto.ClientEnvelope{}
	if err := reader.Read(first); err != nil {
		return protocolHandshake{}, err
	}
	hello := first.GetHello()
	if first.RequestId == 0 || hello == nil {
		_ = writeRequestError(conn, first.RequestId, ports.ProtocolViolation)
		return protocolHandshake{}, ports.NewRuntimeError(ports.ProtocolViolation, errInvalidHello)
	}
	capabilities, err := validateHello(hello)
	if err != nil {
		_ = writeRequestError(conn, first.RequestId, ports.ProtocolViolation)
		return protocolHandshake{}, err
	}
	releaseHandshake()
	generation, admitted := s.claimClient(conn)
	if admitted {
		if err := conn.SetDeadline(noDeadline()); err != nil {
			s.releaseClient(conn, generation)
			return protocolHandshake{}, err
		}
	}
	return protocolHandshake{
		reader:       reader,
		requestID:    first.RequestId,
		capabilities: capabilities,
		generation:   generation,
		admitted:     admitted,
	}, nil
}

func (s *ProtocolServer) serveAdmittedConnection(parent context.Context, conn *net.UnixConn, handshake protocolHandshake) (result error) {
	subscription, err := s.service.Subscribe(parent)
	if err != nil {
		code := ports.RuntimeCodeOf(err)
		if code == 0 {
			code = ports.RuntimeRecoveryRequired
		}
		_ = writeNegotiatedRequestError(conn, handshake.requestID, code, handshake.capabilities)
		return err
	}
	if subscription == nil {
		return ports.NewRuntimeError(ports.RuntimeInvariant, errInvalidRequest)
	}
	defer func() {
		if err := subscription.Close(); err != nil {
			result = errors.Join(result, err)
		}
	}()

	baseline := subscription.PTYs()
	if baseline == nil {
		return ports.NewRuntimeError(ports.RuntimeInvariant, errInvalidRequest)
	}
	var releaseBaselineOnce sync.Once
	releaseBaseline := func() { releaseBaselineOnce.Do(baseline.Release) }
	defer releaseBaseline()
	state := subscription.State()
	barrier := subscription.Barrier()
	events := subscription.Events()

	serverNonce := make([]byte, 16)
	if _, err := rand.Read(serverNonce); err != nil {
		return ports.NewRuntimeError(ports.RuntimeInvariant, err)
	}
	welcome := &sessionproto.ServerEnvelope{
		ResponseTo: handshake.requestID,
		Body: &sessionproto.ServerEnvelope_Welcome{Welcome: &sessionproto.Welcome{
			ProtocolMajor:    protocolMajor,
			ProtocolMinor:    protocolMinor,
			ServerNonce:      serverNonce,
			ServerGeneration: handshake.generation,
			Capabilities:     append([]sessionproto.Capability(nil), handshake.capabilities...),
		}},
	}
	return s.pumpSubscription(parent, conn, handshake, welcome, state, baseline, barrier, events, releaseBaseline)
}

func (s *ProtocolServer) pumpSubscription(
	parent context.Context,
	conn *net.UnixConn,
	handshake protocolHandshake,
	welcome *sessionproto.ServerEnvelope,
	state ports.PersistedState,
	baseline ports.PTYBaseline,
	barrier uint64,
	events <-chan ports.SessionEvent,
	releaseBaseline func(),
) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	queue := newLiveQueue(ports.MaxClientMessages, ports.MaxClientPayload)
	results := make(chan error, 4)
	activity := make(chan struct{}, 1)
	var workers sync.WaitGroup
	finish := func(err error) {
		select {
		case results <- err:
		default:
		}
	}

	workers.Add(4)
	go func() {
		defer workers.Done()
		finish(writeSubscription(ctx, conn, queue, welcome, state, baseline, barrier, handshake.capabilities, releaseBaseline))
	}()
	go func() {
		defer workers.Done()
		finish(pumpSubscriptionEvents(ctx, queue, events, barrier, handshake.capabilities))
	}()
	go func() {
		defer workers.Done()
		finish(s.readClientRequests(ctx, handshake.reader, queue, handshake.capabilities, handshake.requestID, activity))
	}()
	go func() {
		defer workers.Done()
		finish(s.watchHeartbeat(ctx, activity))
	}()

	result := <-results
	cancel()
	queue.Close(result)
	// Unblock server-owned reads and writes without publishing EOF to the peer.
	// The caller closes the socket only after subscription/pin cleanup and the
	// generation-checked active slot release have run.
	_ = conn.SetDeadline(time.Now())
	workers.Wait()
	if errors.Is(result, io.EOF) || errors.Is(result, net.ErrClosed) || errors.Is(result, context.Canceled) || errors.Is(result, errLiveQueueClosed) {
		return nil
	}
	return result
}

func writeSubscription(
	ctx context.Context,
	conn *net.UnixConn,
	queue *liveQueue,
	welcome *sessionproto.ServerEnvelope,
	state ports.PersistedState,
	baseline ports.PTYBaseline,
	barrier uint64,
	capabilities []sessionproto.Capability,
	releaseBaseline func(),
) error {
	if err := sessionproto.Write(conn, welcome); err != nil {
		return err
	}
	if err := writeSessionBaseline(ctx, conn, state, baseline, barrier, capabilities); err != nil {
		return err
	}
	releaseBaseline()
	for {
		frame, err := queue.Pop(ctx)
		if err != nil {
			return err
		}
		if err := writeWire(conn, frame); err != nil {
			return err
		}
	}
}

func pumpSubscriptionEvents(ctx context.Context, queue *liveQueue, events <-chan ports.SessionEvent, barrier uint64, capabilities []sessionproto.Capability) error {
	sequence := newLiveEventSequence(barrier)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case event, open := <-events:
			if !open {
				return errSubscriptionClosed
			}
			if err := enqueueSessionEvent(sequence, queue, event, capabilities); err != nil {
				return err
			}
		}
	}
}

func enqueueSessionEvent(sequence *liveEventSequence, queue *liveQueue, event ports.SessionEvent, capabilities []sessionproto.Capability) error {
	if err := sequence.Accept(event.Sequence); err != nil {
		return err
	}
	frames, err := sessionEventFrames(event, capabilities)
	if err != nil || len(frames) == 0 {
		return err
	}
	return enqueueServerEnvelopes(queue, frames)
}

func (s *ProtocolServer) readClientRequests(
	ctx context.Context,
	reader *sessionproto.Reader,
	queue *liveQueue,
	capabilities []sessionproto.Capability,
	helloRequestID uint64,
	activity chan<- struct{},
) error {
	requestIDs, err := newRequestIDSequence(helloRequestID)
	if err != nil {
		return err
	}
	for {
		envelope := &sessionproto.ClientEnvelope{}
		if err := reader.Read(envelope); err != nil {
			return err
		}
		if err := requestIDs.Accept(envelope.RequestId); err != nil {
			return err
		}
		select {
		case activity <- struct{}{}:
		default:
		}
		response, disconnect, fatal := s.dispatchRequest(ctx, envelope, capabilities)
		if response != nil {
			requestCapability, err := clientRequestCapability(envelope)
			if err != nil {
				return err
			}
			if err := validateServerResponseCapability(response, capabilities, requestCapability); err != nil {
				return err
			}
			response.ResponseTo = envelope.RequestId
			if err := enqueueServerEnvelopes(queue, []*sessionproto.ServerEnvelope{response}); err != nil {
				return err
			}
		}
		if fatal != nil {
			return fatal
		}
		if disconnect {
			return nil
		}
	}
}

func (s *ProtocolServer) watchHeartbeat(ctx context.Context, activity <-chan struct{}) error {
	timer := s.clock.NewTimer(ports.HeartbeatTimeout)
	if timer == nil {
		return ports.NewRuntimeError(ports.RuntimeInvariant, errInvalidRequest)
	}
	defer func() { timer.Stop() }()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C():
			return ports.NewRuntimeError(ports.ProtocolViolation, errHeartbeatExpired)
		case <-activity:
			timer.Stop()
			timer = s.clock.NewTimer(ports.HeartbeatTimeout)
			if timer == nil {
				return ports.NewRuntimeError(ports.RuntimeInvariant, errInvalidRequest)
			}
		}
	}
}
