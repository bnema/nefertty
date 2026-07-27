//go:build linux

package adapters

import (
	"container/list"
	"sort"

	"github.com/bnema/nefertty/internal/adapters/sessionproto"
	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
)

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

func (c *ProtocolClient) consumeProjectionEnvelope(envelope *sessionproto.ServerEnvelope) error {
	if envelope == nil || envelope.Body == nil {
		return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
	c.projectionMu.Lock()
	defer c.projectionMu.Unlock()
	if err := c.validateProjectionSequence(envelope); err != nil {
		c.releaseSnapshotAssembler()
		return err
	}
	if err := c.consumeProjectionBody(envelope); err != nil {
		c.releaseSnapshotAssembler()
		return err
	}
	return nil
}

func (c *ProtocolClient) releaseSnapshotAssembler() {
	if c.assembler == nil {
		return
	}
	c.assembler.release()
	c.assembler = nil
}

func (c *ProtocolClient) validateProjectionSequence(envelope *sessionproto.ServerEnvelope) error {
	if !c.synced {
		if envelope.EventSequence != 0 {
			return ports.NewRuntimeError(ports.ProtocolViolation, errProtocolSequence)
		}
		return nil
	}
	if c.assembler != nil {
		if envelope.EventSequence != c.lastSequence || !isSnapshotContinuation(envelope) {
			return ports.NewRuntimeError(ports.ProtocolViolation, errProtocolSequence)
		}
		return nil
	}
	if envelope.EventSequence == 0 || envelope.EventSequence <= c.lastSequence {
		return ports.NewRuntimeError(ports.ProtocolViolation, errProtocolSequence)
	}
	c.lastSequence = envelope.EventSequence
	return nil
}

func (c *ProtocolClient) consumeProjectionBody(envelope *sessionproto.ServerEnvelope) error {
	switch body := envelope.Body.(type) {
	case *sessionproto.ServerEnvelope_SnapshotBegin:
		return c.consumeSnapshotBegin(body.SnapshotBegin)
	case *sessionproto.ServerEnvelope_SnapshotChunk:
		return c.consumeSnapshotChunk(body.SnapshotChunk)
	case *sessionproto.ServerEnvelope_SnapshotEnd:
		return c.consumeSnapshotEnd(body.SnapshotEnd)
	case *sessionproto.ServerEnvelope_PtyStatus:
		return c.consumePTYStatus(body.PtyStatus)
	case *sessionproto.ServerEnvelope_ReplayBegin:
		return c.consumeReplayBegin(body.ReplayBegin)
	case *sessionproto.ServerEnvelope_PtyOutput:
		return c.consumePTYOutput(body.PtyOutput)
	case *sessionproto.ServerEnvelope_ReplayEnd:
		return c.consumeReplayEnd(body.ReplayEnd)
	case *sessionproto.ServerEnvelope_SyncComplete:
		return c.consumeSyncComplete(body.SyncComplete)
	case *sessionproto.ServerEnvelope_PtyExited:
		return c.consumePTYExited(body.PtyExited)
	case *sessionproto.ServerEnvelope_RuntimeState:
		return c.consumeRuntimeState(body.RuntimeState)
	default:
		return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
}

func (c *ProtocolClient) consumeSnapshotBegin(begin *sessionproto.SnapshotBegin) error {
	if c.assembler != nil || (!c.synced && c.baselinePhase != baselineSnapshotBegin) {
		return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
	assembler, err := newSnapshotAssembler(begin)
	if err != nil {
		return err
	}
	c.assembler = assembler
	if !c.synced {
		c.baselinePhase = baselineSnapshotChunks
	}
	return nil
}

func (c *ProtocolClient) consumeSnapshotChunk(chunk *sessionproto.SnapshotChunk) error {
	if c.assembler == nil || (!c.synced && c.baselinePhase != baselineSnapshotChunks) {
		return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
	return c.assembler.Add(chunk)
}

func (c *ProtocolClient) consumeSnapshotEnd(end *sessionproto.SnapshotEnd) error {
	if c.assembler == nil || (!c.synced && c.baselinePhase != baselineSnapshotChunks) {
		return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
	snapshot, err := c.assembler.Finish(end)
	c.assembler = nil
	if err != nil {
		return err
	}
	if c.synced {
		c.snapshot = snapshot
		return nil
	}
	c.stagedSnapshot = snapshot
	c.baselinePhase = baselineStatuses
	return nil
}

func (c *ProtocolClient) consumePTYStatus(wire *sessionproto.PTYStatus) error {
	if !hasCapability(c.capabilities, sessionproto.Capability_PTY_IO) {
		return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
	status, err := statusFromProto(wire)
	if err != nil {
		return err
	}
	if !c.synced {
		return c.stagePTYStatus(status)
	}
	if _, exists := c.statuses[status.PTYID]; !exists && len(c.statuses) >= c.replayLimits.maxPTYs {
		return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
	c.statuses[status.PTYID] = status
	return nil
}

func (c *ProtocolClient) stagePTYStatus(status ports.PTYStatus) error {
	if c.baselinePhase != baselineStatuses || status.PTYID <= c.lastBaselineStatusID || len(c.stagedStatuses) >= c.replayLimits.maxPTYs {
		return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
	c.stagedStatuses[status.PTYID] = status
	c.lastBaselineStatusID = status.PTYID
	return nil
}

func (c *ProtocolClient) consumeReplayBegin(begin *sessionproto.ReplayBegin) error {
	if err := c.validateReplayBegin(begin); err != nil {
		return err
	}
	ptyID := domain.ObjectID(begin.PtyId)
	span := begin.NextOffset - begin.FirstOffset
	if span > c.replayLimits.ptyBytes || span > c.replayLimits.globalBytes || c.stagedReplayBytes > c.replayLimits.globalBytes-span {
		return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
	c.stagedReplayBytes += span
	c.currentReplay = &ports.PTYReplay{
		PTYID:       ptyID,
		FirstOffset: begin.FirstOffset,
		NextOffset:  begin.NextOffset,
		Truncated:   begin.Truncated,
	}
	c.baselinePhase = baselineReplays
	c.lastBaselineReplayID = ptyID
	return nil
}

func (c *ProtocolClient) validateReplayBegin(begin *sessionproto.ReplayBegin) error {
	if c.synced || !hasCapability(c.capabilities, sessionproto.Capability_RAW_REPLAY) || c.currentReplay != nil || begin == nil {
		return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
	ptyID := domain.ObjectID(begin.PtyId)
	validPhase := c.baselinePhase == baselineStatuses || c.baselinePhase == baselineReplays
	if !ptyID.Valid() || !validPhase || ptyID <= c.lastBaselineReplayID || len(c.stagedReplays) >= c.replayLimits.maxPTYs || begin.FirstOffset > begin.NextOffset {
		return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
	return nil
}

func (c *ProtocolClient) consumePTYOutput(output *sessionproto.PTYOutput) error {
	requiredCapability := sessionproto.Capability_PTY_IO
	if c.currentReplay != nil {
		requiredCapability = sessionproto.Capability_RAW_REPLAY
	}
	if !hasCapability(c.capabilities, requiredCapability) || !validPTYOutput(output) {
		return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
	if c.currentReplay != nil {
		return c.stageReplayOutput(output)
	}
	if !c.synced {
		return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
	return c.replays.Append(output)
}

func validPTYOutput(output *sessionproto.PTYOutput) bool {
	return output != nil && output.PtyId != 0 && len(output.Data) != 0 && len(output.Data) <= ports.MaxPTYChunkBytes
}

func (c *ProtocolClient) stageReplayOutput(output *sessionproto.PTYOutput) error {
	if c.stagedReplayChunks >= c.replayLimits.maxChunks {
		return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
	if err := appendReplayChunk(c.currentReplay, output); err != nil {
		return err
	}
	c.stagedReplayChunks++
	return nil
}

func (c *ProtocolClient) consumeReplayEnd(end *sessionproto.ReplayEnd) error {
	if !hasCapability(c.capabilities, sessionproto.Capability_RAW_REPLAY) || c.synced || c.baselinePhase != baselineReplays || c.currentReplay == nil || end == nil {
		return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
	if domain.ObjectID(end.PtyId) != c.currentReplay.PTYID || replayObservedNext(*c.currentReplay) != c.currentReplay.NextOffset {
		return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
	replay := *c.currentReplay
	c.stagedReplays[replay.PTYID] = replay
	c.currentReplay = nil
	return nil
}

func (c *ProtocolClient) consumeSyncComplete(complete *sessionproto.SyncComplete) error {
	validPhase := c.baselinePhase == baselineStatuses || c.baselinePhase == baselineReplays
	if c.synced || complete == nil || !validPhase || c.assembler != nil || c.currentReplay != nil || c.stagedSnapshot == nil {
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
	c.lastSequence = complete.EventSequence
	c.baselinePhase = baselineComplete
	c.syncOnce.Do(func() { close(c.syncComplete) })
	return nil
}

func (c *ProtocolClient) consumePTYExited(exited *sessionproto.PTYExited) error {
	if !hasCapability(c.capabilities, sessionproto.Capability_PTY_IO) || !c.synced || exited == nil || exited.PtyId == 0 || exited.LeafId == 0 {
		return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
	ptyID := domain.ObjectID(exited.PtyId)
	delete(c.statuses, ptyID)
	c.replays.Delete(ptyID)
	return nil
}

func (c *ProtocolClient) consumeRuntimeState(wire *sessionproto.RuntimeState) error {
	if !hasCapability(c.capabilities, sessionproto.Capability_RUNTIME_ERRORS) || !c.synced {
		return ports.NewRuntimeError(ports.ProtocolViolation, errUnexpectedResponse)
	}
	state, err := runtimeStateFromProto(wire)
	if err != nil {
		return err
	}
	c.runtimeState = state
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
		oldest := p.global.Front()
		if oldest == nil {
			return ports.NewRuntimeError(ports.RuntimeInvariant, errUnexpectedResponse)
		}
		p.evictOldest(oldest.Value.(projectionChunkKey).ptyID)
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

func (p *clientReplayProjection) Delete(ptyID domain.ObjectID) {
	if p == nil {
		return
	}
	replay, exists := p.replays[ptyID]
	if !exists {
		return
	}
	for _, chunk := range replay.Chunks {
		key := projectionChunkKey{ptyID: ptyID, offset: chunk.Offset}
		if element := p.elements[key]; element != nil {
			p.global.Remove(element)
			delete(p.elements, key)
		}
		p.bytes -= uint64(len(chunk.Data))
	}
	delete(p.replays, ptyID)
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
