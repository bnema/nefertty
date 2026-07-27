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
	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
)

var (
	errProtocolAlreadyServed = errors.New("protocol server Serve already called")
	errInvalidRequest        = errors.New("invalid protocol request")
	errHeartbeatExpired      = errors.New("protocol heartbeat expired")
	errSubscriptionClosed    = errors.New("session subscription closed")
)

type activeProtocolClient struct {
	generation uint64
	conn       *net.UnixConn
}

type protocolServerConfig struct {
	handshakeTimeout time.Duration
}

// ProtocolServerOption configures bounded server connection handling.
type ProtocolServerOption func(*protocolServerConfig)

// WithProtocolHandshakeTimeout overrides the deadline for receiving Hello.
func WithProtocolHandshakeTimeout(timeout time.Duration) ProtocolServerOption {
	return func(config *protocolServerConfig) { config.handshakeTimeout = timeout }
}

// ProtocolServer serves one authenticated local session-protocol client.
type ProtocolServer struct {
	service ports.SessionService
	clock   ports.Clock
	socket  *sessionSocket

	mu             sync.Mutex
	serveStarted   bool
	stopped        bool
	serveDone      chan struct{}
	serveErr       error
	serveCtx       context.Context
	connections    map[*net.UnixConn]struct{}
	active         *activeProtocolClient
	nextGeneration uint64
	handshakeSlots chan struct{}
	handshakeTime  time.Duration
	handlers       sync.WaitGroup

	stopOnce  sync.Once
	closeOnce sync.Once
	closeErr  error
}

func NewProtocolServer(service ports.SessionService, clock ports.Clock, options ...ProtocolServerOption) (*ProtocolServer, error) {
	if service == nil || clock == nil {
		return nil, ports.NewRuntimeError(ports.RuntimeInvariant, errInvalidRequest)
	}
	config := protocolServerConfig{handshakeTimeout: ports.ProtocolHandshakeTimeout}
	for _, option := range options {
		if option == nil {
			return nil, ports.NewRuntimeError(ports.RuntimeInvariant, errInvalidRequest)
		}
		option(&config)
	}
	if config.handshakeTimeout <= 0 {
		return nil, ports.NewRuntimeError(ports.RuntimeInvariant, errInvalidRequest)
	}
	socket, err := listenSessionSocket()
	if err != nil {
		return nil, err
	}
	return &ProtocolServer{
		service:        service,
		clock:          clock,
		socket:         socket,
		serveDone:      make(chan struct{}),
		connections:    make(map[*net.UnixConn]struct{}),
		handshakeSlots: make(chan struct{}, ports.MaxPendingHandshakes),
		handshakeTime:  config.handshakeTimeout,
	}, nil
}

func (s *ProtocolServer) Serve(ctx context.Context) error {
	if s == nil {
		return ports.NewRuntimeError(ports.RuntimeInvariant, errInvalidRequest)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	if s.serveStarted {
		s.mu.Unlock()
		return ports.NewRuntimeError(ports.RuntimeInvariant, errProtocolAlreadyServed)
	}
	s.serveStarted = true
	s.serveCtx = ctx
	stopped := s.stopped
	s.mu.Unlock()
	defer func() {
		s.handlers.Wait()
		close(s.serveDone)
	}()
	if stopped {
		return nil
	}

	watchDone := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			s.shutdownConnections()
		case <-watchDone:
		}
	}()
	defer close(watchDone)

	for {
		conn, err := s.socket.listener.AcceptUnix()
		if err != nil {
			s.mu.Lock()
			stopped = s.stopped
			s.mu.Unlock()
			if stopped || ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			if temporary, ok := err.(interface{ Temporary() bool }); ok && temporary.Temporary() {
				continue
			}
			s.mu.Lock()
			s.serveErr = err
			s.mu.Unlock()
			return err
		}
		if !s.reserveHandshake() {
			_ = conn.Close()
			continue
		}
		s.mu.Lock()
		if s.stopped {
			s.mu.Unlock()
			s.releaseHandshake()
			_ = conn.Close()
			return nil
		}
		s.connections[conn] = struct{}{}
		s.handlers.Add(1)
		s.mu.Unlock()
		go func() {
			defer s.handlers.Done()
			var releaseOnce sync.Once
			releaseHandshake := func() { releaseOnce.Do(s.releaseHandshake) }
			defer releaseHandshake()
			_ = s.handleConnection(ctx, conn, releaseHandshake)
			s.mu.Lock()
			delete(s.connections, conn)
			s.mu.Unlock()
			_ = conn.Close()
		}()
	}
}

func (s *ProtocolServer) reserveHandshake() bool {
	select {
	case s.handshakeSlots <- struct{}{}:
		return true
	default:
		return false
	}
}

func (s *ProtocolServer) releaseHandshake() { <-s.handshakeSlots }

func (s *ProtocolServer) handleConnection(parent context.Context, conn *net.UnixConn, releaseHandshake func()) error {
	if err := conn.SetDeadline(time.Now().Add(s.handshakeTime)); err != nil {
		return err
	}
	if err := validateSessionPeer(conn); err != nil {
		return err
	}
	reader := sessionproto.NewReader(conn)
	first := &sessionproto.ClientEnvelope{}
	if err := reader.Read(first); err != nil {
		return err
	}
	hello := first.GetHello()
	if first.RequestId == 0 || hello == nil {
		_ = writeRequestError(conn, first.RequestId, ports.ProtocolViolation)
		return ports.NewRuntimeError(ports.ProtocolViolation, errInvalidHello)
	}
	capabilities, err := validateHello(hello)
	if err != nil {
		_ = writeRequestError(conn, first.RequestId, ports.ProtocolViolation)
		return err
	}
	if err := conn.SetDeadline(noDeadline()); err != nil {
		return err
	}
	releaseHandshake()
	generation, admitted := s.claimClient(conn)
	if !admitted {
		return sessionproto.Write(conn, &sessionproto.ServerEnvelope{
			ResponseTo: first.RequestId,
			Body:       &sessionproto.ServerEnvelope_Busy{Busy: &sessionproto.Busy{}},
		})
	}
	defer s.releaseClient(conn, generation)

	subscription, err := s.service.Subscribe(parent)
	if err != nil {
		code := ports.RuntimeCodeOf(err)
		if code == 0 {
			code = ports.RuntimeRecoveryRequired
		}
		_ = writeNegotiatedRequestError(conn, first.RequestId, code, capabilities)
		return err
	}
	if subscription == nil {
		return ports.NewRuntimeError(ports.RuntimeInvariant, errInvalidRequest)
	}
	defer subscription.Close()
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
		ResponseTo: first.RequestId,
		Body: &sessionproto.ServerEnvelope_Welcome{Welcome: &sessionproto.Welcome{
			ProtocolMajor:    protocolMajor,
			ProtocolMinor:    protocolMinor,
			ServerNonce:      serverNonce,
			ServerGeneration: generation,
			Capabilities:     append([]sessionproto.Capability(nil), capabilities...),
		}},
	}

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
		if err := sessionproto.Write(conn, welcome); err != nil {
			finish(err)
			return
		}
		if err := writeSessionBaseline(ctx, conn, state, baseline, barrier, capabilities); err != nil {
			finish(err)
			return
		}
		releaseBaseline()
		for {
			frame, err := queue.Pop(ctx)
			if err != nil {
				finish(err)
				return
			}
			if err := writeWire(conn, frame); err != nil {
				finish(err)
				return
			}
		}
	}()
	go func() {
		defer workers.Done()
		sequence := newLiveEventSequence(barrier)
		for {
			select {
			case <-ctx.Done():
				return
			case event, open := <-events:
				if !open {
					finish(errSubscriptionClosed)
					return
				}
				err := sequence.Accept(event.Sequence)
				var frames []*sessionproto.ServerEnvelope
				if err == nil {
					frames, err = sessionEventFrames(event, capabilities)
				}
				if err == nil && len(frames) != 0 {
					err = enqueueServerEnvelopes(queue, frames)
				}
				if err != nil {
					finish(err)
					return
				}
			}
		}
	}()
	go func() {
		defer workers.Done()
		finish(s.readClientRequests(ctx, reader, queue, capabilities, first.RequestId, activity))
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

func (s *ProtocolServer) dispatchRequest(ctx context.Context, envelope *sessionproto.ClientEnvelope, capabilities []sessionproto.Capability) (*sessionproto.ServerEnvelope, bool, error) {
	switch body := envelope.Body.(type) {
	case *sessionproto.ClientEnvelope_ApplyCommand:
		if !hasCapability(capabilities, sessionproto.Capability_SESSION_COMMANDS) {
			return requestError(ports.ProtocolViolation), false, ports.NewRuntimeError(ports.ProtocolViolation, errInvalidRequest)
		}
		command, err := commandFromProto(body.ApplyCommand)
		if err != nil {
			return requestError(ports.ProtocolViolation), false, err
		}
		state, err := s.service.Apply(ctx, command)
		if err != nil {
			if code := ports.CodeOf(err); code != "" {
				return &sessionproto.ServerEnvelope{Body: &sessionproto.ServerEnvelope_CommandResult{CommandResult: &sessionproto.CommandResult{ErrorCode: string(code)}}}, false, nil
			}
			code := ports.RuntimeCodeOf(err)
			if code == 0 {
				code = ports.RuntimeInvariant
			}
			return requestError(code), false, nil
		}
		if state.Snapshot == nil {
			return requestError(ports.RuntimeInvariant), false, nil
		}
		return &sessionproto.ServerEnvelope{Body: &sessionproto.ServerEnvelope_CommandResult{CommandResult: &sessionproto.CommandResult{Revision: state.Snapshot.Revision()}}}, false, nil
	case *sessionproto.ClientEnvelope_WritePty:
		if !hasCapability(capabilities, sessionproto.Capability_PTY_IO) || body.WritePty == nil || body.WritePty.PtyId == 0 || len(body.WritePty.Data) == 0 || len(body.WritePty.Data) > ports.MaxPTYChunkBytes {
			return requestError(ports.ProtocolViolation), false, ports.NewRuntimeError(ports.ProtocolViolation, errInvalidRequest)
		}
		if err := s.service.WritePTY(ctx, domain.ObjectID(body.WritePty.PtyId), body.WritePty.Data); err != nil {
			return requestErrorCode(err), false, nil
		}
		return commandSuccess(), false, nil
	case *sessionproto.ClientEnvelope_ResizePty:
		if !hasCapability(capabilities, sessionproto.Capability_PTY_IO) || body.ResizePty == nil || body.ResizePty.PtyId == 0 {
			return requestError(ports.ProtocolViolation), false, ports.NewRuntimeError(ports.ProtocolViolation, errInvalidRequest)
		}
		size, err := ports.NewPTYSize(body.ResizePty.Rows, body.ResizePty.Cols)
		if err != nil {
			return requestError(ports.ProtocolViolation), false, err
		}
		if err := s.service.ResizePTY(ctx, domain.ObjectID(body.ResizePty.PtyId), size); err != nil {
			return requestErrorCode(err), false, nil
		}
		return commandSuccess(), false, nil
	case *sessionproto.ClientEnvelope_Ping:
		if body.Ping == nil || len(body.Ping.Nonce) == 0 || len(body.Ping.Nonce) > maxHandshakeNonceBytes {
			return requestError(ports.ProtocolViolation), false, ports.NewRuntimeError(ports.ProtocolViolation, errInvalidRequest)
		}
		return &sessionproto.ServerEnvelope{Body: &sessionproto.ServerEnvelope_Pong{Pong: &sessionproto.Pong{Nonce: append([]byte(nil), body.Ping.Nonce...)}}}, false, nil
	case *sessionproto.ClientEnvelope_Disconnect:
		if body.Disconnect == nil {
			return nil, false, ports.NewRuntimeError(ports.ProtocolViolation, errInvalidRequest)
		}
		return nil, true, nil
	default:
		return requestError(ports.ProtocolViolation), false, ports.NewRuntimeError(ports.ProtocolViolation, errInvalidRequest)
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

func (s *ProtocolServer) claimClient(conn *net.UnixConn) (uint64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped || s.active != nil {
		return 0, false
	}
	if s.nextGeneration == ^uint64(0) {
		return 0, false
	}
	s.nextGeneration++
	s.active = &activeProtocolClient{generation: s.nextGeneration, conn: conn}
	return s.nextGeneration, true
}

func (s *ProtocolServer) releaseClient(conn *net.UnixConn, generation uint64) {
	s.mu.Lock()
	if s.active != nil && s.active.conn == conn && s.active.generation == generation {
		s.active = nil
	}
	s.mu.Unlock()
}

func (s *ProtocolServer) shutdownConnections() {
	s.mu.Lock()
	s.stopped = true
	listener := s.socket.listener
	connections := make([]*net.UnixConn, 0, len(s.connections))
	for conn := range s.connections {
		connections = append(connections, conn)
	}
	s.mu.Unlock()
	_ = listener.Close()
	for _, conn := range connections {
		_ = conn.Close()
	}
}

func (s *ProtocolServer) Stop(ctx context.Context) error {
	if s == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.stopOnce.Do(s.shutdownConnections)
	s.mu.Lock()
	started := s.serveStarted
	s.mu.Unlock()
	if !started {
		return nil
	}
	select {
	case <-s.serveDone:
		s.mu.Lock()
		err := s.serveErr
		s.mu.Unlock()
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *ProtocolServer) Close() error {
	if s == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		s.closeErr = s.Stop(context.Background())
		if err := s.socket.Close(); err != nil {
			s.closeErr = errors.Join(s.closeErr, err)
		}
	})
	return s.closeErr
}

func enqueueServerEnvelopes(queue *liveQueue, envelopes []*sessionproto.ServerEnvelope) error {
	frames := make([][]byte, 0, len(envelopes))
	for _, envelope := range envelopes {
		var frame wireBuffer
		if err := sessionproto.Write(&frame, envelope); err != nil {
			return err
		}
		frames = append(frames, frame.bytes)
	}
	return queue.PushBatch(frames)
}

type wireBuffer struct{ bytes []byte }

func (b *wireBuffer) Write(data []byte) (int, error) {
	b.bytes = append(b.bytes, data...)
	return len(data), nil
}

func writeWire(writer io.Writer, data []byte) error {
	for len(data) != 0 {
		written, err := writer.Write(data)
		if written < 0 || written > len(data) {
			return io.ErrShortWrite
		}
		data = data[written:]
		if err != nil {
			return err
		}
		if written == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

func validateServerResponseCapability(envelope *sessionproto.ServerEnvelope, capabilities []sessionproto.Capability, requestCapability sessionproto.Capability) error {
	return validateResponseCapability(envelope, capabilities, requestCapability)
}

func commandSuccess() *sessionproto.ServerEnvelope {
	return &sessionproto.ServerEnvelope{Body: &sessionproto.ServerEnvelope_CommandResult{CommandResult: &sessionproto.CommandResult{}}}
}

func requestErrorCode(err error) *sessionproto.ServerEnvelope {
	code := ports.RuntimeCodeOf(err)
	if code == 0 {
		code = ports.RuntimeInvariant
	}
	return requestError(code)
}

func requestError(code ports.RuntimeErrorCode) *sessionproto.ServerEnvelope {
	wireCode, err := runtimeCodeToProto(code)
	if err != nil {
		wireCode = sessionproto.RuntimeErrorCode_RUNTIME_INVARIANT
	}
	return &sessionproto.ServerEnvelope{Body: &sessionproto.ServerEnvelope_Error{Error: &sessionproto.Error{Code: wireCode}}}
}

func writeNegotiatedRequestError(writer io.Writer, responseTo uint64, code ports.RuntimeErrorCode, capabilities []sessionproto.Capability) error {
	if !hasCapability(capabilities, sessionproto.Capability_RUNTIME_ERRORS) {
		return nil
	}
	return writeRequestError(writer, responseTo, code)
}

func writeRequestError(writer io.Writer, responseTo uint64, code ports.RuntimeErrorCode) error {
	envelope := requestError(code)
	envelope.ResponseTo = responseTo
	return sessionproto.Write(writer, envelope)
}
