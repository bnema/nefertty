//go:build linux

package adapters

import (
	"container/list"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"sort"
	"sync"
	"time"

	"github.com/bnema/nefertty/internal/adapters/sessionproto"
	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
)

var (
	errProtocolClientServed = errors.New("protocol client Serve already called")
	errUnexpectedResponse   = errors.New("unexpected protocol response")
	errProtocolSequence     = errors.New("invalid protocol event sequence")
)

type protocolResponse struct {
	envelope *sessionproto.ServerEnvelope
	err      error
}

type pendingProtocolResponse struct {
	responses  chan protocolResponse
	capability sessionproto.Capability
}

type clientReplayLimits struct {
	ptyBytes    uint64
	globalBytes uint64
	maxPTYs     int
	maxChunks   int
}

func defaultClientReplayLimits() clientReplayLimits {
	return clientReplayLimits{
		ptyBytes:    ports.MaxReplayPTYBytes,
		globalBytes: ports.MaxReplayLiveBytes,
		maxPTYs:     ports.MaxClientProjectionPTYs,
		maxChunks:   ports.MaxClientReplayChunks,
	}
}

type projectionChunkKey struct {
	ptyID  domain.ObjectID
	offset uint64
}

type clientReplayProjection struct {
	replays  map[domain.ObjectID]ports.PTYReplay
	global   list.List
	elements map[projectionChunkKey]*list.Element
	bytes    uint64
	limits   clientReplayLimits
}

type baselinePhase uint8

const (
	baselineSnapshotBegin baselinePhase = iota
	baselineSnapshotChunks
	baselineStatuses
	baselineReplays
	baselineComplete
)

// ProtocolClient is a reconnectable projection client for the local session
// protocol. A new Dial may replace a disconnected instance without affecting
// the server-owned PTYs.
type ProtocolClient struct {
	clock        ports.Clock
	conn         *net.UnixConn
	reader       *sessionproto.Reader
	capabilities []sessionproto.Capability
	generation   uint64

	writeMu sync.Mutex
	mu      sync.Mutex
	served  bool
	closed  bool
	nextID  uint64
	pending map[uint64]pendingProtocolResponse

	projectionMu sync.RWMutex
	snapshot     *domain.Snapshot
	statuses     map[domain.ObjectID]ports.PTYStatus
	replays      *clientReplayProjection
	replayLimits clientReplayLimits
	runtimeState ports.RuntimeState
	lastSequence uint64

	stagedSnapshot       *domain.Snapshot
	stagedStatuses       map[domain.ObjectID]ports.PTYStatus
	stagedReplays        map[domain.ObjectID]ports.PTYReplay
	stagedReplayBytes    uint64
	stagedReplayChunks   int
	assembler            *snapshotAssembler
	currentReplay        *ports.PTYReplay
	baselinePhase        baselinePhase
	lastBaselineStatusID domain.ObjectID
	lastBaselineReplayID domain.ObjectID
	synced               bool
	syncComplete         chan struct{}
	syncOnce             sync.Once
	closedSignal         chan struct{}
	closeOnce            sync.Once
	closeErr             error
}

func DialProtocolClient(ctx context.Context, clock ports.Clock) (*ProtocolClient, error) {
	if clock == nil {
		return nil, ports.NewRuntimeError(ports.RuntimeInvariant, errInvalidRequest)
	}
	conn, err := dialOwnedSessionSocket(ctx)
	if err != nil {
		return nil, err
	}
	replayLimits := defaultClientReplayLimits()
	client := &ProtocolClient{
		clock:          clock,
		conn:           conn,
		reader:         sessionproto.NewReader(conn),
		pending:        make(map[uint64]pendingProtocolResponse),
		statuses:       make(map[domain.ObjectID]ports.PTYStatus),
		replays:        newClientReplayProjection(replayLimits),
		replayLimits:   replayLimits,
		stagedStatuses: make(map[domain.ObjectID]ports.PTYStatus),
		stagedReplays:  make(map[domain.ObjectID]ports.PTYReplay),
		syncComplete:   make(chan struct{}),
		closedSignal:   make(chan struct{}),
		nextID:         1,
	}
	if err := client.handshake(ctx); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return client, nil
}

func dialOwnedSessionSocket(ctx context.Context) (*net.UnixConn, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	dirFD, _, err := openStoreDirectory()
	if err != nil {
		return nil, err
	}
	path := fmt.Sprintf("/proc/self/fd/%d/%s", dirFD, sessionSocketFilename)
	connection, dialErr := (&net.Dialer{}).DialContext(ctx, "unix", path)
	closeErr := closeUnixFD(dirFD, nil)
	if dialErr != nil {
		return nil, errors.Join(dialErr, closeErr)
	}
	if closeErr != nil {
		_ = connection.Close()
		return nil, closeErr
	}
	unixConn, ok := connection.(*net.UnixConn)
	if !ok {
		_ = connection.Close()
		return nil, ports.NewRuntimeError(ports.ProtocolViolation, errNonUnixConnection)
	}
	if err := validateSessionPeer(unixConn); err != nil {
		_ = unixConn.Close()
		return nil, err
	}
	return unixConn, nil
}

func (c *ProtocolClient) handshake(ctx context.Context) error {
	nonce := make([]byte, 16)
	if _, err := rand.Read(nonce); err != nil {
		return ports.NewRuntimeError(ports.RuntimeInvariant, err)
	}
	hello := &sessionproto.ClientEnvelope{RequestId: 1, Body: &sessionproto.ClientEnvelope_Hello{Hello: &sessionproto.Hello{
		ProtocolMajor: protocolMajor,
		ProtocolMinor: protocolMinor,
		ClientNonce:   nonce,
		Capabilities:  serverCapabilities(),
	}}}
	if deadline, ok := ctx.Deadline(); ok {
		if err := c.conn.SetDeadline(deadline); err != nil {
			return err
		}
		defer c.conn.SetDeadline(noDeadline())
	}
	if err := sessionproto.Write(c.conn, hello); err != nil {
		return err
	}
	response := &sessionproto.ServerEnvelope{}
	if err := c.reader.Read(response); err != nil {
		return err
	}
	if response.ResponseTo != 1 {
		return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
	if response.GetBusy() != nil {
		return ports.NewRuntimeError(ports.ClientBusy, nil)
	}
	if wireError := response.GetError(); wireError != nil {
		return runtimeErrorFromProto(wireError.Code)
	}
	welcome := response.GetWelcome()
	if welcome == nil || welcome.ProtocolMajor != protocolMajor || welcome.ProtocolMinor > protocolMinor ||
		len(welcome.ServerNonce) == 0 || len(welcome.ServerNonce) > maxHandshakeNonceBytes || welcome.ServerGeneration == 0 {
		return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
	seen := make(map[sessionproto.Capability]struct{}, len(welcome.Capabilities))
	for _, capability := range welcome.Capabilities {
		if !hasCapability(serverCapabilities(), capability) {
			return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
		}
		if _, duplicate := seen[capability]; duplicate {
			return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
		}
		seen[capability] = struct{}{}
	}
	c.capabilities = append([]sessionproto.Capability(nil), welcome.Capabilities...)
	c.generation = welcome.ServerGeneration
	return nil
}

func noDeadline() (zeroTime time.Time) { return zeroTime }

func (c *ProtocolClient) Serve(ctx context.Context) error {
	if c == nil {
		return ports.NewRuntimeError(ports.RuntimeInvariant, errInvalidRequest)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	c.mu.Lock()
	if c.served {
		c.mu.Unlock()
		return ports.NewRuntimeError(ports.RuntimeInvariant, errProtocolClientServed)
	}
	c.served = true
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return nil
	}

	serveCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make(chan error, 2)
	go func() { results <- c.readLoop(serveCtx) }()
	go func() { results <- c.heartbeatLoop(serveCtx) }()
	var result error
	select {
	case result = <-results:
	case <-ctx.Done():
		result = ctx.Err()
	case <-c.closedSignal:
		result = net.ErrClosed
	}
	cancel()
	_ = c.conn.Close()
	c.failPending(result)
	<-results
	if errors.Is(result, context.Canceled) || errors.Is(result, net.ErrClosed) {
		return result
	}
	return result
}

func (c *ProtocolClient) readLoop(ctx context.Context) error {
	for {
		envelope := &sessionproto.ServerEnvelope{}
		if err := c.reader.Read(envelope); err != nil {
			return err
		}
		if envelope.ResponseTo != 0 {
			if envelope.EventSequence != 0 || !isResponseEnvelope(envelope) {
				return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
			}
			if err := c.deliverResponse(envelope); err != nil {
				return err
			}
			continue
		}
		if err := c.consumeProjectionEnvelope(envelope); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
}

func isResponseEnvelope(envelope *sessionproto.ServerEnvelope) bool {
	return envelope.GetCommandResult() != nil || envelope.GetError() != nil || envelope.GetPong() != nil
}

func validateResponseCapability(envelope *sessionproto.ServerEnvelope, capabilities []sessionproto.Capability, requestCapability sessionproto.Capability) error {
	if envelope == nil {
		return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
	switch envelope.Body.(type) {
	case *sessionproto.ServerEnvelope_CommandResult:
		if (requestCapability != sessionproto.Capability_SESSION_COMMANDS && requestCapability != sessionproto.Capability_PTY_IO) ||
			!hasCapability(capabilities, requestCapability) {
			return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
		}
	case *sessionproto.ServerEnvelope_Error:
		if !hasCapability(capabilities, sessionproto.Capability_RUNTIME_ERRORS) {
			return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
		}
	case *sessionproto.ServerEnvelope_Pong:
		if requestCapability != sessionproto.Capability_CAPABILITY_UNSPECIFIED {
			return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
		}
	default:
		return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
	return nil
}

func (c *ProtocolClient) deliverResponse(envelope *sessionproto.ServerEnvelope) error {
	c.mu.Lock()
	pending, exists := c.pending[envelope.ResponseTo]
	if !exists {
		c.mu.Unlock()
		return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
	if err := validateResponseCapability(envelope, c.capabilities, pending.capability); err != nil {
		c.mu.Unlock()
		return err
	}
	delete(c.pending, envelope.ResponseTo)
	c.mu.Unlock()
	pending.responses <- protocolResponse{envelope: envelope}
	return nil
}

func (c *ProtocolClient) consumeProjectionEnvelope(envelope *sessionproto.ServerEnvelope) error {
	if envelope == nil || envelope.Body == nil {
		return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
	c.projectionMu.Lock()
	defer c.projectionMu.Unlock()
	if c.synced {
		if c.assembler != nil {
			if envelope.EventSequence != c.lastSequence || !isSnapshotContinuation(envelope) {
				return ports.NewRuntimeError(ports.ProtocolViolation, errProtocolSequence)
			}
		} else {
			if envelope.EventSequence == 0 || envelope.EventSequence <= c.lastSequence {
				return ports.NewRuntimeError(ports.ProtocolViolation, errProtocolSequence)
			}
			c.lastSequence = envelope.EventSequence
		}
	} else if envelope.EventSequence != 0 {
		return ports.NewRuntimeError(ports.ProtocolViolation, errProtocolSequence)
	}

	switch body := envelope.Body.(type) {
	case *sessionproto.ServerEnvelope_SnapshotBegin:
		if c.assembler != nil || (!c.synced && c.baselinePhase != baselineSnapshotBegin) {
			return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
		}
		assembler, err := newSnapshotAssembler(body.SnapshotBegin)
		if err != nil {
			return err
		}
		c.assembler = assembler
		if !c.synced {
			c.baselinePhase = baselineSnapshotChunks
		}
	case *sessionproto.ServerEnvelope_SnapshotChunk:
		if c.assembler == nil || (!c.synced && c.baselinePhase != baselineSnapshotChunks) {
			return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
		}
		return c.assembler.Add(body.SnapshotChunk)
	case *sessionproto.ServerEnvelope_SnapshotEnd:
		if c.assembler == nil || (!c.synced && c.baselinePhase != baselineSnapshotChunks) {
			return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
		}
		snapshot, err := c.assembler.Finish(body.SnapshotEnd)
		c.assembler = nil
		if err != nil {
			return err
		}
		if c.synced {
			c.snapshot = snapshot
		} else {
			c.stagedSnapshot = snapshot
			c.baselinePhase = baselineStatuses
		}
	case *sessionproto.ServerEnvelope_PtyStatus:
		if !hasCapability(c.capabilities, sessionproto.Capability_PTY_IO) {
			return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
		}
		status, err := statusFromProto(body.PtyStatus)
		if err != nil {
			return err
		}
		if !c.synced {
			if c.baselinePhase != baselineStatuses || status.PTYID <= c.lastBaselineStatusID || len(c.stagedStatuses) >= c.replayLimits.maxPTYs {
				return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
			}
			c.stagedStatuses[status.PTYID] = status
			c.lastBaselineStatusID = status.PTYID
		} else {
			if _, exists := c.statuses[status.PTYID]; !exists && len(c.statuses) >= c.replayLimits.maxPTYs {
				return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
			}
			c.statuses[status.PTYID] = status
		}
	case *sessionproto.ServerEnvelope_ReplayBegin:
		ptyID := domain.ObjectID(0)
		if body.ReplayBegin != nil {
			ptyID = domain.ObjectID(body.ReplayBegin.PtyId)
		}
		if c.synced || !hasCapability(c.capabilities, sessionproto.Capability_RAW_REPLAY) || c.currentReplay != nil || body.ReplayBegin == nil ||
			!ptyID.Valid() || (c.baselinePhase != baselineStatuses && c.baselinePhase != baselineReplays) ||
			ptyID <= c.lastBaselineReplayID || len(c.stagedReplays) >= c.replayLimits.maxPTYs || body.ReplayBegin.FirstOffset > body.ReplayBegin.NextOffset {
			return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
		}
		span := body.ReplayBegin.NextOffset - body.ReplayBegin.FirstOffset
		if span > c.replayLimits.ptyBytes || span > c.replayLimits.globalBytes || c.stagedReplayBytes > c.replayLimits.globalBytes-span {
			return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
		}
		c.stagedReplayBytes += span
		c.currentReplay = &ports.PTYReplay{
			PTYID:       ptyID,
			FirstOffset: body.ReplayBegin.FirstOffset,
			NextOffset:  body.ReplayBegin.NextOffset,
			Truncated:   body.ReplayBegin.Truncated,
		}
		c.baselinePhase = baselineReplays
		c.lastBaselineReplayID = ptyID
	case *sessionproto.ServerEnvelope_PtyOutput:
		requiredCapability := sessionproto.Capability_PTY_IO
		if c.currentReplay != nil {
			requiredCapability = sessionproto.Capability_RAW_REPLAY
		}
		if !hasCapability(c.capabilities, requiredCapability) || body.PtyOutput == nil || body.PtyOutput.PtyId == 0 || len(body.PtyOutput.Data) == 0 || len(body.PtyOutput.Data) > ports.MaxPTYChunkBytes {
			return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
		}
		if c.currentReplay != nil {
			if c.stagedReplayChunks >= c.replayLimits.maxChunks {
				return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
			}
			if err := appendReplayChunk(c.currentReplay, body.PtyOutput); err != nil {
				return err
			}
			c.stagedReplayChunks++
			return nil
		}
		if !c.synced {
			return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
		}
		return c.replays.Append(body.PtyOutput)
	case *sessionproto.ServerEnvelope_ReplayEnd:
		if !hasCapability(c.capabilities, sessionproto.Capability_RAW_REPLAY) || c.synced || c.baselinePhase != baselineReplays || c.currentReplay == nil || body.ReplayEnd == nil || domain.ObjectID(body.ReplayEnd.PtyId) != c.currentReplay.PTYID || replayObservedNext(*c.currentReplay) != c.currentReplay.NextOffset {
			return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
		}
		replay := *c.currentReplay
		c.stagedReplays[replay.PTYID] = replay
		c.currentReplay = nil
	case *sessionproto.ServerEnvelope_SyncComplete:
		if c.synced || body.SyncComplete == nil || (c.baselinePhase != baselineStatuses && c.baselinePhase != baselineReplays) || c.assembler != nil || c.currentReplay != nil || c.stagedSnapshot == nil {
			return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
		}
		projection, err := clientReplayProjectionFromBaseline(c.replayLimits, c.stagedReplays)
		if err != nil {
			return err
		}
		c.synced = true
		c.snapshot = c.stagedSnapshot
		c.statuses = c.stagedStatuses
		c.replays = projection
		c.stagedSnapshot = nil
		c.stagedStatuses = nil
		c.stagedReplays = nil
		c.lastSequence = body.SyncComplete.EventSequence
		c.baselinePhase = baselineComplete
		c.syncOnce.Do(func() { close(c.syncComplete) })
	case *sessionproto.ServerEnvelope_PtyExited:
		if !hasCapability(c.capabilities, sessionproto.Capability_PTY_IO) || !c.synced || body.PtyExited == nil || body.PtyExited.PtyId == 0 || body.PtyExited.LeafId == 0 {
			return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
		}
		delete(c.statuses, domain.ObjectID(body.PtyExited.PtyId))
	case *sessionproto.ServerEnvelope_RuntimeState:
		if !hasCapability(c.capabilities, sessionproto.Capability_RUNTIME_ERRORS) || !c.synced {
			return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
		}
		state, err := runtimeStateFromProto(body.RuntimeState)
		if err != nil {
			return err
		}
		c.runtimeState = state
	default:
		return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
	return nil
}

func isSnapshotContinuation(envelope *sessionproto.ServerEnvelope) bool {
	if envelope == nil {
		return false
	}
	switch envelope.Body.(type) {
	case *sessionproto.ServerEnvelope_SnapshotChunk, *sessionproto.ServerEnvelope_SnapshotEnd:
		return true
	default:
		return false
	}
}

func statusFromProto(status *sessionproto.PTYStatus) (ports.PTYStatus, error) {
	if status == nil || status.LeafId == 0 || status.PtyId == 0 || status.Pid <= 0 || status.Pgid <= 0 ||
		int64(int(status.Pid)) != status.Pid || int64(int(status.Pgid)) != status.Pgid {
		return ports.PTYStatus{}, ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
	size, err := ports.NewPTYSize(status.Rows, status.Cols)
	if err != nil {
		return ports.PTYStatus{}, err
	}
	return ports.PTYStatus{LeafID: domain.ObjectID(status.LeafId), PTYID: domain.ObjectID(status.PtyId), PID: int(status.Pid), PGID: int(status.Pgid), Size: size}, nil
}

func appendReplayChunk(replay *ports.PTYReplay, output *sessionproto.PTYOutput) error {
	if domain.ObjectID(output.PtyId) != replay.PTYID || output.Offset != replayObservedNext(*replay) ||
		output.Offset > replay.NextOffset || uint64(len(output.Data)) > replay.NextOffset-output.Offset {
		return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
	replay.Chunks = append(replay.Chunks, ports.ReplayChunk{Offset: output.Offset, Data: append([]byte(nil), output.Data...)})
	return nil
}

func replayObservedNext(replay ports.PTYReplay) uint64 {
	if len(replay.Chunks) == 0 {
		return replay.FirstOffset
	}
	last := replay.Chunks[len(replay.Chunks)-1]
	return last.Offset + uint64(len(last.Data))
}

func newClientReplayProjection(limits clientReplayLimits) *clientReplayProjection {
	return &clientReplayProjection{
		replays:  make(map[domain.ObjectID]ports.PTYReplay),
		elements: make(map[projectionChunkKey]*list.Element),
		limits:   limits,
	}
}

func clientReplayProjectionFromBaseline(limits clientReplayLimits, source map[domain.ObjectID]ports.PTYReplay) (*clientReplayProjection, error) {
	projection := newClientReplayProjection(limits)
	ptyIDs := make([]domain.ObjectID, 0, len(source))
	for ptyID := range source {
		ptyIDs = append(ptyIDs, ptyID)
	}
	sort.Slice(ptyIDs, func(first, second int) bool { return ptyIDs[first] < ptyIDs[second] })
	for _, ptyID := range ptyIDs {
		replay := source[ptyID]
		if len(source) > limits.maxPTYs || !ptyID.Valid() || replay.PTYID != ptyID || replay.FirstOffset > replay.NextOffset {
			return nil, ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
		}
		span := replay.NextOffset - replay.FirstOffset
		if span > limits.ptyBytes || span > limits.globalBytes || projection.bytes > limits.globalBytes-span {
			return nil, ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
		}
		observed := replay.FirstOffset
		for _, chunk := range replay.Chunks {
			if len(chunk.Data) == 0 || len(chunk.Data) > ports.MaxPTYChunkBytes || chunk.Offset != observed ||
				chunk.Offset > replay.NextOffset || uint64(len(chunk.Data)) > replay.NextOffset-chunk.Offset {
				return nil, ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
			}
			if projection.global.Len() >= limits.maxChunks {
				return nil, ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
			}
			key := projectionChunkKey{ptyID: ptyID, offset: chunk.Offset}
			projection.elements[key] = projection.global.PushBack(key)
			observed += uint64(len(chunk.Data))
		}
		if observed != replay.NextOffset {
			return nil, ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
		}
		projection.replays[ptyID] = replay
		projection.bytes += span
	}
	return projection, nil
}

func (p *clientReplayProjection) Append(output *sessionproto.PTYOutput) error {
	if p == nil || output == nil || output.PtyId == 0 || len(output.Data) == 0 || len(output.Data) > ports.MaxPTYChunkBytes ||
		output.Offset > ^uint64(0)-uint64(len(output.Data)) {
		return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
	ptyID := domain.ObjectID(output.PtyId)
	replay := p.replays[ptyID]
	if replay.PTYID == 0 {
		if len(p.replays) >= p.limits.maxPTYs {
			return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
		}
		replay = ports.PTYReplay{PTYID: ptyID, FirstOffset: output.Offset, NextOffset: output.Offset}
	}
	if output.Offset != replay.NextOffset {
		return ports.NewRuntimeError(ports.ProtocolViolation, errProtocolSequence)
	}
	replay.Chunks = append(replay.Chunks, ports.ReplayChunk{Offset: output.Offset, Data: append([]byte(nil), output.Data...)})
	replay.NextOffset = output.Offset + uint64(len(output.Data))
	p.replays[ptyID] = replay
	key := projectionChunkKey{ptyID: ptyID, offset: output.Offset}
	p.elements[key] = p.global.PushBack(key)
	p.bytes += uint64(len(output.Data))

	for replay := p.replays[ptyID]; replay.NextOffset-replay.FirstOffset > p.limits.ptyBytes; replay = p.replays[ptyID] {
		p.evictOldest(ptyID)
	}
	for len(p.elements) > p.limits.maxChunks {
		oldest := p.global.Front().Value.(projectionChunkKey)
		p.evictOldest(oldest.ptyID)
	}
	for p.bytes > p.limits.globalBytes {
		oldest := p.global.Front()
		if oldest == nil {
			return ports.NewRuntimeError(ports.RuntimeInvariant, errUnexpectedResponse)
		}
		p.evictOldest(oldest.Value.(projectionChunkKey).ptyID)
	}
	return nil
}

func (p *clientReplayProjection) evictOldest(ptyID domain.ObjectID) {
	replay := p.replays[ptyID]
	chunk := replay.Chunks[0]
	key := projectionChunkKey{ptyID: ptyID, offset: chunk.Offset}
	p.global.Remove(p.elements[key])
	delete(p.elements, key)
	p.bytes -= uint64(len(chunk.Data))
	copy(replay.Chunks, replay.Chunks[1:])
	replay.Chunks[len(replay.Chunks)-1] = ports.ReplayChunk{}
	replay.Chunks = replay.Chunks[:len(replay.Chunks)-1]
	replay.Truncated = true
	if len(replay.Chunks) == 0 {
		replay.FirstOffset = replay.NextOffset
	} else {
		replay.FirstOffset = replay.Chunks[0].Offset
	}
	p.replays[ptyID] = replay
}

func (p *clientReplayProjection) Replays() []ports.PTYReplay {
	if p == nil {
		return nil
	}
	replays := make([]ports.PTYReplay, 0, len(p.replays))
	for _, replay := range p.replays {
		replays = append(replays, clonePTYReplay(replay))
	}
	sort.Slice(replays, func(first, second int) bool { return replays[first].PTYID < replays[second].PTYID })
	return replays
}

func runtimeStateFromProto(state *sessionproto.RuntimeState) (ports.RuntimeState, error) {
	if state == nil || !validProtoRuntimeCode(state.ErrorCode) {
		return 0, ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
	if state.PersistenceErrorCode != "" {
		if _, valid := persistenceCodeFromWire(state.PersistenceErrorCode); !valid {
			return 0, ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
		}
	}
	if state.State == sessionproto.RuntimeStateValue_RUNTIME_READY &&
		(state.ErrorCode != sessionproto.RuntimeErrorCode_RUNTIME_ERROR_CODE_UNSPECIFIED || state.PersistenceErrorCode != "" || state.RetryAfterMillis != 0) {
		return 0, ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
	switch state.State {
	case sessionproto.RuntimeStateValue_RUNTIME_READY:
		return ports.RuntimeReady, nil
	case sessionproto.RuntimeStateValue_RUNTIME_DEGRADED:
		return ports.RuntimeDegraded, nil
	case sessionproto.RuntimeStateValue_RUNTIME_RECOVERY_REQUIRED_STATE:
		return ports.RuntimeStateRecoveryRequired, nil
	default:
		return 0, ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
}

func (c *ProtocolClient) heartbeatLoop(ctx context.Context) error {
	for {
		timer := c.clock.NewTimer(ports.HeartbeatInterval)
		if timer == nil {
			return ports.NewRuntimeError(ports.RuntimeInvariant, errInvalidRequest)
		}
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C():
		}
		timer.Stop()
		nonce := make([]byte, 16)
		if _, err := rand.Read(nonce); err != nil {
			return err
		}
		response, err := c.request(ctx, &sessionproto.ClientEnvelope{Body: &sessionproto.ClientEnvelope_Ping{Ping: &sessionproto.Ping{Nonce: nonce}}})
		if err != nil {
			return err
		}
		pong := response.GetPong()
		if pong == nil || string(pong.Nonce) != string(nonce) {
			return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
		}
	}
}

func (c *ProtocolClient) request(ctx context.Context, envelope *sessionproto.ClientEnvelope) (*sessionproto.ServerEnvelope, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if envelope == nil || envelope.Body == nil {
		return nil, ports.NewRuntimeError(ports.ProtocolViolation, errInvalidRequest)
	}

	// Allocation and transmission share the write critical section so request
	// IDs reach the wire in the same strictly increasing order they are issued.
	c.writeMu.Lock()
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		c.writeMu.Unlock()
		return nil, net.ErrClosed
	}
	if c.nextID == ^uint64(0) {
		c.mu.Unlock()
		c.writeMu.Unlock()
		return nil, ports.NewRuntimeError(ports.RuntimeInvariant, errInvalidRequest)
	}
	c.nextID++
	requestID := c.nextID
	pending := make(chan protocolResponse, 1)
	capability, err := clientRequestCapability(envelope)
	if err != nil {
		c.mu.Unlock()
		c.writeMu.Unlock()
		return nil, err
	}
	c.pending[requestID] = pendingProtocolResponse{responses: pending, capability: capability}
	c.mu.Unlock()

	envelope.RequestId = requestID
	err = sessionproto.Write(c.conn, envelope)
	c.writeMu.Unlock()
	if err != nil {
		c.removePending(requestID)
		return nil, err
	}
	select {
	case response := <-pending:
		return response.envelope, response.err
	case <-ctx.Done():
		c.removePending(requestID)
		return nil, ctx.Err()
	case <-c.closedSignal:
		c.removePending(requestID)
		return nil, net.ErrClosed
	}
}

func clientRequestCapability(envelope *sessionproto.ClientEnvelope) (sessionproto.Capability, error) {
	if envelope == nil {
		return 0, ports.NewRuntimeError(ports.ProtocolViolation, errInvalidRequest)
	}
	switch envelope.Body.(type) {
	case *sessionproto.ClientEnvelope_ApplyCommand:
		return sessionproto.Capability_SESSION_COMMANDS, nil
	case *sessionproto.ClientEnvelope_WritePty, *sessionproto.ClientEnvelope_ResizePty:
		return sessionproto.Capability_PTY_IO, nil
	case *sessionproto.ClientEnvelope_Ping:
		return sessionproto.Capability_CAPABILITY_UNSPECIFIED, nil
	default:
		return 0, ports.NewRuntimeError(ports.ProtocolViolation, errInvalidRequest)
	}
}

func (c *ProtocolClient) removePending(requestID uint64) {
	c.mu.Lock()
	delete(c.pending, requestID)
	c.mu.Unlock()
}

func (c *ProtocolClient) failPending(cause error) {
	c.mu.Lock()
	pending := c.pending
	c.pending = make(map[uint64]pendingProtocolResponse)
	c.mu.Unlock()
	for _, waiter := range pending {
		waiter.responses <- protocolResponse{err: cause}
	}
}

func (c *ProtocolClient) apply(ctx context.Context, command *sessionproto.ApplyCommand) (uint64, error) {
	if !hasCapability(c.capabilities, sessionproto.Capability_SESSION_COMMANDS) {
		return 0, ports.NewRuntimeError(ports.ProtocolViolation, errInvalidRequest)
	}
	response, err := c.request(ctx, &sessionproto.ClientEnvelope{Body: &sessionproto.ClientEnvelope_ApplyCommand{ApplyCommand: command}})
	if err != nil {
		return 0, err
	}
	if wireError := response.GetError(); wireError != nil {
		return 0, runtimeErrorFromProto(wireError.Code)
	}
	result := response.GetCommandResult()
	if result == nil {
		return 0, ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
	if result.ErrorCode != "" {
		code, valid := persistenceCodeFromWire(result.ErrorCode)
		if !valid {
			return 0, ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
		}
		return 0, ports.NewError(code, nil)
	}
	return result.Revision, nil
}

func (c *ProtocolClient) CreateMonitor(ctx context.Context, expectedRevision uint64) (uint64, error) {
	return c.apply(ctx, &sessionproto.ApplyCommand{ExpectedRevision: expectedRevision, Command: &sessionproto.ApplyCommand_CreateMonitor{CreateMonitor: &sessionproto.CreateMonitor{}}})
}

func (c *ProtocolClient) CreateScreen(ctx context.Context, expectedRevision uint64, monitorID domain.ObjectID) (uint64, error) {
	return c.apply(ctx, &sessionproto.ApplyCommand{ExpectedRevision: expectedRevision, Command: &sessionproto.ApplyCommand_CreateScreen{CreateScreen: &sessionproto.CreateScreen{MonitorId: uint64(monitorID)}}})
}

func (c *ProtocolClient) ActivateScreen(ctx context.Context, expectedRevision uint64, monitorID, screenID domain.ObjectID) (uint64, error) {
	return c.apply(ctx, &sessionproto.ApplyCommand{ExpectedRevision: expectedRevision, Command: &sessionproto.ApplyCommand_ActivateScreen{ActivateScreen: &sessionproto.ActivateScreen{MonitorId: uint64(monitorID), ScreenId: uint64(screenID)}}})
}

func (c *ProtocolClient) RemoveScreen(ctx context.Context, expectedRevision uint64, screenID domain.ObjectID) (uint64, error) {
	return c.apply(ctx, &sessionproto.ApplyCommand{ExpectedRevision: expectedRevision, Command: &sessionproto.ApplyCommand_RemoveScreen{RemoveScreen: &sessionproto.RemoveScreen{ScreenId: uint64(screenID)}}})
}

func (c *ProtocolClient) RemoveMonitor(ctx context.Context, expectedRevision uint64, monitorID domain.ObjectID) (uint64, error) {
	return c.apply(ctx, &sessionproto.ApplyCommand{ExpectedRevision: expectedRevision, Command: &sessionproto.ApplyCommand_RemoveMonitor{RemoveMonitor: &sessionproto.RemoveMonitor{MonitorId: uint64(monitorID)}}})
}

func (c *ProtocolClient) SetOutputBindingHint(ctx context.Context, expectedRevision uint64, monitorID domain.ObjectID, hint *domain.OutputBindingHint) (uint64, error) {
	return c.apply(ctx, &sessionproto.ApplyCommand{ExpectedRevision: expectedRevision, Command: &sessionproto.ApplyCommand_SetOutputBindingHint{SetOutputBindingHint: &sessionproto.SetOutputBindingHint{MonitorId: uint64(monitorID), Hint: bindingHintToProto(hint)}}})
}

func (c *ProtocolClient) CreateLeaf(ctx context.Context, expectedRevision uint64, screenID domain.ObjectID) (uint64, error) {
	return c.apply(ctx, &sessionproto.ApplyCommand{ExpectedRevision: expectedRevision, Command: &sessionproto.ApplyCommand_CreateLeaf{CreateLeaf: &sessionproto.CreateLeaf{ScreenId: uint64(screenID)}}})
}

func (c *ProtocolClient) SplitLeaf(ctx context.Context, expectedRevision uint64, targetID domain.ObjectID, placement domain.Placement) (uint64, error) {
	wirePlacement, err := placementToProto(placement)
	if err != nil {
		return 0, err
	}
	return c.apply(ctx, &sessionproto.ApplyCommand{ExpectedRevision: expectedRevision, Command: &sessionproto.ApplyCommand_SplitLeaf{SplitLeaf: &sessionproto.SplitLeaf{TargetId: uint64(targetID), Placement: wirePlacement}}})
}

func (c *ProtocolClient) ResizeSplit(ctx context.Context, expectedRevision uint64, splitID domain.ObjectID, ratio domain.SplitRatio) (uint64, error) {
	return c.apply(ctx, &sessionproto.ApplyCommand{ExpectedRevision: expectedRevision, Command: &sessionproto.ApplyCommand_ResizeSplit{ResizeSplit: &sessionproto.ResizeSplit{SplitId: uint64(splitID), RatioTenThousandths: uint32(ratio.TenThousandths())}}})
}

func (c *ProtocolClient) SetFocusedLeaf(ctx context.Context, expectedRevision uint64, screenID, leafID domain.ObjectID) (uint64, error) {
	return c.apply(ctx, &sessionproto.ApplyCommand{ExpectedRevision: expectedRevision, Command: &sessionproto.ApplyCommand_SetFocusedLeaf{SetFocusedLeaf: &sessionproto.SetFocusedLeaf{ScreenId: uint64(screenID), LeafId: uint64(leafID)}}})
}

func (c *ProtocolClient) CloseLeaf(ctx context.Context, expectedRevision uint64, leafID domain.ObjectID) (uint64, error) {
	return c.apply(ctx, &sessionproto.ApplyCommand{ExpectedRevision: expectedRevision, Command: &sessionproto.ApplyCommand_CloseLeaf{CloseLeaf: &sessionproto.CloseLeaf{LeafId: uint64(leafID)}}})
}

func (c *ProtocolClient) MoveSubtreeRelative(ctx context.Context, expectedRevision uint64, sourceID, targetID domain.ObjectID, placement domain.Placement) (uint64, error) {
	wirePlacement, err := placementToProto(placement)
	if err != nil {
		return 0, err
	}
	return c.apply(ctx, &sessionproto.ApplyCommand{ExpectedRevision: expectedRevision, Command: &sessionproto.ApplyCommand_MoveSubtree{MoveSubtree: &sessionproto.MoveSubtree{SourceId: uint64(sourceID), Destination: &sessionproto.MoveSubtree_Relative{Relative: &sessionproto.RelativeDestination{TargetId: uint64(targetID), Placement: wirePlacement}}}}})
}

func (c *ProtocolClient) MoveSubtreeToEmptyScreen(ctx context.Context, expectedRevision uint64, sourceID, screenID domain.ObjectID) (uint64, error) {
	return c.apply(ctx, &sessionproto.ApplyCommand{ExpectedRevision: expectedRevision, Command: &sessionproto.ApplyCommand_MoveSubtree{MoveSubtree: &sessionproto.MoveSubtree{SourceId: uint64(sourceID), Destination: &sessionproto.MoveSubtree_EmptyScreen{EmptyScreen: &sessionproto.EmptyScreenDestination{ScreenId: uint64(screenID)}}}}})
}

func placementToProto(placement domain.Placement) (sessionproto.Placement, error) {
	switch placement {
	case domain.PlacementLeft:
		return sessionproto.Placement_PLACEMENT_LEFT, nil
	case domain.PlacementRight:
		return sessionproto.Placement_PLACEMENT_RIGHT, nil
	case domain.PlacementAbove:
		return sessionproto.Placement_PLACEMENT_ABOVE, nil
	case domain.PlacementBelow:
		return sessionproto.Placement_PLACEMENT_BELOW, nil
	default:
		return 0, ports.NewRuntimeError(ports.ProtocolViolation, errInvalidRequest)
	}
}

func (c *ProtocolClient) WritePTY(ctx context.Context, ptyID domain.ObjectID, data []byte) error {
	if !hasCapability(c.capabilities, sessionproto.Capability_PTY_IO) || !ptyID.Valid() || len(data) == 0 || len(data) > ports.MaxPTYChunkBytes {
		return ports.NewRuntimeError(ports.ProtocolViolation, errInvalidRequest)
	}
	response, err := c.request(ctx, &sessionproto.ClientEnvelope{Body: &sessionproto.ClientEnvelope_WritePty{WritePty: &sessionproto.WritePTY{PtyId: uint64(ptyID), Data: append([]byte(nil), data...)}}})
	return requestResultError(response, err)
}

func (c *ProtocolClient) ResizePTY(ctx context.Context, ptyID domain.ObjectID, size ports.PTYSize) error {
	if !hasCapability(c.capabilities, sessionproto.Capability_PTY_IO) || !ptyID.Valid() || !size.Valid() {
		return ports.NewRuntimeError(ports.ProtocolViolation, errInvalidRequest)
	}
	response, err := c.request(ctx, &sessionproto.ClientEnvelope{Body: &sessionproto.ClientEnvelope_ResizePty{ResizePty: &sessionproto.ResizePTY{PtyId: uint64(ptyID), Rows: uint32(size.Rows), Cols: uint32(size.Cols)}}})
	return requestResultError(response, err)
}

func requestResultError(response *sessionproto.ServerEnvelope, err error) error {
	if err != nil {
		return err
	}
	if wireError := response.GetError(); wireError != nil {
		return runtimeErrorFromProto(wireError.Code)
	}
	if response.GetCommandResult() == nil {
		return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
	return nil
}

func validProtoRuntimeCode(code sessionproto.RuntimeErrorCode) bool {
	return code >= sessionproto.RuntimeErrorCode_RUNTIME_ERROR_CODE_UNSPECIFIED && code <= sessionproto.RuntimeErrorCode_CLIENT_BUSY
}

func runtimeErrorFromProto(code sessionproto.RuntimeErrorCode) error {
	switch code {
	case sessionproto.RuntimeErrorCode_PTY_UNAVAILABLE:
		return ports.NewRuntimeError(ports.PTYUnavailable, nil)
	case sessionproto.RuntimeErrorCode_PTY_NOT_FOUND:
		return ports.NewRuntimeError(ports.PTYNotFound, nil)
	case sessionproto.RuntimeErrorCode_RUNTIME_INVARIANT:
		return ports.NewRuntimeError(ports.RuntimeInvariant, nil)
	case sessionproto.RuntimeErrorCode_RUNTIME_OVERFLOW:
		return ports.NewRuntimeError(ports.RuntimeOverflow, nil)
	case sessionproto.RuntimeErrorCode_RUNTIME_RECOVERY_REQUIRED:
		return ports.NewRuntimeError(ports.RuntimeRecoveryRequired, nil)
	case sessionproto.RuntimeErrorCode_PROTOCOL_VIOLATION:
		return ports.NewRuntimeError(ports.ProtocolViolation, nil)
	case sessionproto.RuntimeErrorCode_CLIENT_BUSY:
		return ports.NewRuntimeError(ports.ClientBusy, nil)
	default:
		return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
}

func persistenceCodeFromWire(value string) (ports.ErrorCode, bool) {
	codes := []ports.ErrorCode{
		ports.RuntimeDirUnavailable, ports.UnsafePath, ports.OpenTimeout, ports.OpenFailed,
		ports.UnknownVersion, ports.CorruptStore, ports.LimitExceeded, ports.PersistedConflict,
		ports.IntentCollision, ports.InvalidIntentID, ports.AckNotHead, ports.StorageIO,
		ports.StorageCommitUncertain, ports.RecoveryRequired, ports.Closed,
	}
	for _, code := range codes {
		if value == string(code) {
			return code, true
		}
	}
	return "", false
}

func (c *ProtocolClient) SyncComplete() <-chan struct{} { return c.syncComplete }

func (c *ProtocolClient) Snapshot() *domain.Snapshot {
	c.projectionMu.RLock()
	defer c.projectionMu.RUnlock()
	return c.snapshot
}

func (c *ProtocolClient) PTYStatuses() []ports.PTYStatus {
	c.projectionMu.RLock()
	defer c.projectionMu.RUnlock()
	statuses := make([]ports.PTYStatus, 0, len(c.statuses))
	for _, status := range c.statuses {
		statuses = append(statuses, status)
	}
	sort.Slice(statuses, func(first, second int) bool { return statuses[first].PTYID < statuses[second].PTYID })
	return statuses
}

func (c *ProtocolClient) PTYReplays() []ports.PTYReplay {
	c.projectionMu.RLock()
	defer c.projectionMu.RUnlock()
	return c.replays.Replays()
}

func clonePTYReplay(replay ports.PTYReplay) ports.PTYReplay {
	copyReplay := replay
	copyReplay.Chunks = make([]ports.ReplayChunk, len(replay.Chunks))
	for index, chunk := range replay.Chunks {
		copyReplay.Chunks[index] = ports.ReplayChunk{Offset: chunk.Offset, Data: append([]byte(nil), chunk.Data...)}
	}
	return copyReplay
}

func (c *ProtocolClient) Close() error {
	if c == nil {
		return nil
	}
	c.closeOnce.Do(func() {
		c.writeMu.Lock()
		c.mu.Lock()
		c.closed = true
		if c.nextID != ^uint64(0) {
			c.nextID++
			requestID := c.nextID
			_ = sessionproto.Write(c.conn, &sessionproto.ClientEnvelope{RequestId: requestID, Body: &sessionproto.ClientEnvelope_Disconnect{Disconnect: &sessionproto.Disconnect{}}})
		}
		close(c.closedSignal)
		c.mu.Unlock()
		c.writeMu.Unlock()
		c.closeErr = c.conn.Close()
		if errors.Is(c.closeErr, net.ErrClosed) {
			c.closeErr = nil
		}
		c.failPending(net.ErrClosed)
	})
	return c.closeErr
}
