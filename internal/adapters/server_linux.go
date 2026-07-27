//go:build linux

package adapters

import (
	"context"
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

func (s *ProtocolServer) dispatchRequest(ctx context.Context, envelope *sessionproto.ClientEnvelope, capabilities []sessionproto.Capability) (*sessionproto.ServerEnvelope, bool, error) {
	switch body := envelope.Body.(type) {
	case *sessionproto.ClientEnvelope_ApplyCommand:
		return s.dispatchApplyCommand(ctx, body.ApplyCommand, capabilities)
	case *sessionproto.ClientEnvelope_WritePty:
		return s.dispatchWritePTY(ctx, body.WritePty, capabilities)
	case *sessionproto.ClientEnvelope_ResizePty:
		return s.dispatchResizePTY(ctx, body.ResizePty, capabilities)
	case *sessionproto.ClientEnvelope_Ping:
		return dispatchPing(body.Ping)
	case *sessionproto.ClientEnvelope_Disconnect:
		return dispatchDisconnect(body.Disconnect)
	default:
		return invalidProtocolRequest()
	}
}

func (s *ProtocolServer) dispatchApplyCommand(ctx context.Context, apply *sessionproto.ApplyCommand, capabilities []sessionproto.Capability) (*sessionproto.ServerEnvelope, bool, error) {
	if !hasCapability(capabilities, sessionproto.Capability_SESSION_COMMANDS) {
		return invalidProtocolRequest()
	}
	command, err := commandFromProto(apply)
	if err != nil {
		return requestError(ports.ProtocolViolation), false, err
	}
	state, err := s.service.Apply(ctx, command)
	if err != nil {
		return applyCommandError(err), false, nil
	}
	if state.Snapshot == nil {
		return requestError(ports.RuntimeInvariant), false, nil
	}
	result := &sessionproto.CommandResult{Revision: state.Snapshot.Revision()}
	return &sessionproto.ServerEnvelope{Body: &sessionproto.ServerEnvelope_CommandResult{CommandResult: result}}, false, nil
}

func applyCommandError(err error) *sessionproto.ServerEnvelope {
	if code := ports.CodeOf(err); code != "" {
		result := &sessionproto.CommandResult{ErrorCode: string(code)}
		return &sessionproto.ServerEnvelope{Body: &sessionproto.ServerEnvelope_CommandResult{CommandResult: result}}
	}
	return requestErrorCode(err)
}

func (s *ProtocolServer) dispatchWritePTY(ctx context.Context, write *sessionproto.WritePTY, capabilities []sessionproto.Capability) (*sessionproto.ServerEnvelope, bool, error) {
	if !hasCapability(capabilities, sessionproto.Capability_PTY_IO) || write == nil || write.PtyId == 0 || len(write.Data) == 0 || len(write.Data) > ports.MaxPTYChunkBytes {
		return invalidProtocolRequest()
	}
	if err := s.service.WritePTY(ctx, domain.ObjectID(write.PtyId), write.Data); err != nil {
		return requestErrorCode(err), false, nil
	}
	return commandSuccess(), false, nil
}

func (s *ProtocolServer) dispatchResizePTY(ctx context.Context, resize *sessionproto.ResizePTY, capabilities []sessionproto.Capability) (*sessionproto.ServerEnvelope, bool, error) {
	if !hasCapability(capabilities, sessionproto.Capability_PTY_IO) || resize == nil || resize.PtyId == 0 {
		return invalidProtocolRequest()
	}
	size, err := ports.NewPTYSize(resize.Rows, resize.Cols)
	if err != nil {
		return requestError(ports.ProtocolViolation), false, err
	}
	if err := s.service.ResizePTY(ctx, domain.ObjectID(resize.PtyId), size); err != nil {
		return requestErrorCode(err), false, nil
	}
	return commandSuccess(), false, nil
}

func dispatchPing(ping *sessionproto.Ping) (*sessionproto.ServerEnvelope, bool, error) {
	if ping == nil || len(ping.Nonce) == 0 || len(ping.Nonce) > maxHandshakeNonceBytes {
		return invalidProtocolRequest()
	}
	pong := &sessionproto.Pong{Nonce: append([]byte(nil), ping.Nonce...)}
	return &sessionproto.ServerEnvelope{Body: &sessionproto.ServerEnvelope_Pong{Pong: pong}}, false, nil
}

func dispatchDisconnect(disconnect *sessionproto.Disconnect) (*sessionproto.ServerEnvelope, bool, error) {
	if disconnect == nil {
		return nil, false, ports.NewRuntimeError(ports.ProtocolViolation, errInvalidRequest)
	}
	return nil, true, nil
}

func invalidProtocolRequest() (*sessionproto.ServerEnvelope, bool, error) {
	return requestError(ports.ProtocolViolation), false, ports.NewRuntimeError(ports.ProtocolViolation, errInvalidRequest)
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
