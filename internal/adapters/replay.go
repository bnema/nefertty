package adapters

import (
	"container/list"
	"context"
	"errors"
	"math"
	"sort"
	"sync"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
)

var (
	errReplayChunkSize = errors.New("invalid replay chunk size")
	errReplayOffset    = errors.New("replay offset overflow")
	errReplayPinLimit  = errors.New("replay pinned-byte limit exceeded")
)

type replayLimits struct {
	chunkBytes  int
	ptyBytes    int
	liveBytes   int
	pinnedBytes int
}

func defaultReplayLimits() replayLimits {
	return replayLimits{
		chunkBytes:  ports.MaxPTYChunkBytes,
		ptyBytes:    ports.MaxReplayPTYBytes,
		liveBytes:   ports.MaxReplayLiveBytes,
		pinnedBytes: ports.MaxReplayPinnedBytes,
	}
}

type replayChunk struct {
	ptyID  domain.ObjectID
	offset uint64
	data   []byte
	pins   uint32
	live   bool
	local  *list.Element
	global *list.Element
}

type ptyReplay struct {
	chunks     list.List
	bytes      int
	nextOffset uint64
	truncated  bool
}

type replayStore struct {
	mu sync.Mutex

	byPTY  map[domain.ObjectID]*ptyReplay
	global list.List

	liveByteCount   int
	pinnedByteCount int
	pinnedRefBytes  int
	limits          replayLimits
}

func newReplayStore(limits replayLimits) *replayStore {
	return &replayStore{
		byPTY:  make(map[domain.ObjectID]*ptyReplay),
		limits: limits,
	}
}

func (s *replayStore) append(ptyID domain.ObjectID, data []byte) (ports.PTYOutput, error) {
	if len(data) == 0 || len(data) > s.limits.chunkBytes {
		return ports.PTYOutput{}, ports.NewRuntimeError(ports.RuntimeInvariant, errReplayChunkSize)
	}
	stored := append([]byte(nil), data...)

	s.mu.Lock()
	defer s.mu.Unlock()

	replay := s.byPTY[ptyID]
	if replay == nil {
		replay = &ptyReplay{}
		s.byPTY[ptyID] = replay
	}
	if uint64(len(stored)) > math.MaxUint64-replay.nextOffset {
		return ports.PTYOutput{}, ports.NewRuntimeError(ports.RuntimeInvariant, errReplayOffset)
	}
	offset := replay.nextOffset
	replay.nextOffset += uint64(len(stored))

	chunk := &replayChunk{ptyID: ptyID, offset: offset, data: stored, live: true}
	chunk.local = replay.chunks.PushBack(chunk)
	chunk.global = s.global.PushBack(chunk)
	replay.bytes += len(stored)
	s.liveByteCount += len(stored)

	for replay.bytes > s.limits.ptyBytes {
		s.evict(replay.chunks.Front().Value.(*replayChunk))
	}
	for s.liveByteCount > s.limits.liveBytes {
		s.evict(s.global.Front().Value.(*replayChunk))
	}

	return ports.PTYOutput{PTYID: ptyID, Offset: offset, Data: append([]byte(nil), stored...)}, nil
}

func (s *replayStore) evict(chunk *replayChunk) {
	if !chunk.live {
		return
	}
	replay := s.byPTY[chunk.ptyID]
	replay.chunks.Remove(chunk.local)
	s.global.Remove(chunk.global)
	replay.bytes -= len(chunk.data)
	s.liveByteCount -= len(chunk.data)
	replay.truncated = true
	chunk.live = false
	chunk.local = nil
	chunk.global = nil
	if chunk.pins != 0 {
		s.pinnedByteCount += len(chunk.data)
	}
}

func (s *replayStore) retire(ptyID domain.ObjectID) {
	s.mu.Lock()
	defer s.mu.Unlock()

	replay := s.byPTY[ptyID]
	if replay == nil {
		return
	}
	for element := replay.chunks.Front(); element != nil; {
		next := element.Next()
		s.evict(element.Value.(*replayChunk))
		element = next
	}
	delete(s.byPTY, ptyID)
}

type pinnedReplay struct {
	ptyID                   domain.ObjectID
	firstOffset, nextOffset uint64
	truncated               bool
	chunks                  []*replayChunk
}

type replayBaseline struct {
	mu       sync.Mutex
	store    *replayStore
	statuses []ports.PTYStatus
	replays  []pinnedReplay
	released bool
}

func (s *replayStore) baseline(ctx context.Context) (*replayBaseline, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	additionalPinnedBytes := 0
	for element := s.global.Front(); element != nil; element = element.Next() {
		chunk := element.Value.(*replayChunk)
		if chunk.pins == 0 {
			additionalPinnedBytes += len(chunk.data)
		}
	}
	if additionalPinnedBytes > s.limits.pinnedBytes-s.pinnedRefBytes {
		return nil, ports.NewRuntimeError(ports.RuntimeOverflow, errReplayPinLimit)
	}

	ptyIDs := make([]domain.ObjectID, 0, len(s.byPTY))
	for ptyID := range s.byPTY {
		ptyIDs = append(ptyIDs, ptyID)
	}
	sort.Slice(ptyIDs, func(i, j int) bool { return ptyIDs[i] < ptyIDs[j] })

	baseline := &replayBaseline{store: s, replays: make([]pinnedReplay, 0, len(ptyIDs))}
	for _, ptyID := range ptyIDs {
		replay := s.byPTY[ptyID]
		pinned := pinnedReplay{
			ptyID:      ptyID,
			nextOffset: replay.nextOffset,
			truncated:  replay.truncated,
			chunks:     make([]*replayChunk, 0, replay.chunks.Len()),
		}
		if front := replay.chunks.Front(); front != nil {
			pinned.firstOffset = front.Value.(*replayChunk).offset
		} else {
			pinned.firstOffset = replay.nextOffset
		}
		for element := replay.chunks.Front(); element != nil; element = element.Next() {
			chunk := element.Value.(*replayChunk)
			if chunk.pins == 0 {
				s.pinnedRefBytes += len(chunk.data)
			}
			chunk.pins++
			pinned.chunks = append(pinned.chunks, chunk)
		}
		baseline.replays = append(baseline.replays, pinned)
	}
	return baseline, nil
}

func (b *replayBaseline) Statuses() []ports.PTYStatus {
	return append([]ports.PTYStatus(nil), b.statuses...)
}

func (b *replayBaseline) Replays() []ports.PTYReplay {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.released {
		return nil
	}
	replays := make([]ports.PTYReplay, len(b.replays))
	for index, pinned := range b.replays {
		replay := ports.PTYReplay{
			PTYID:       pinned.ptyID,
			FirstOffset: pinned.firstOffset,
			NextOffset:  pinned.nextOffset,
			Truncated:   pinned.truncated,
			Chunks:      make([]ports.ReplayChunk, len(pinned.chunks)),
		}
		for chunkIndex, chunk := range pinned.chunks {
			replay.Chunks[chunkIndex] = ports.ReplayChunk{
				Offset: chunk.offset,
				Data:   append([]byte(nil), chunk.data...),
			}
		}
		replays[index] = replay
	}
	return replays
}

func (b *replayBaseline) Release() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.released {
		return
	}

	b.store.mu.Lock()
	for _, replay := range b.replays {
		for _, chunk := range replay.chunks {
			chunk.pins--
			if chunk.pins != 0 {
				continue
			}
			b.store.pinnedRefBytes -= len(chunk.data)
			if !chunk.live {
				b.store.pinnedByteCount -= len(chunk.data)
			}
		}
	}
	b.store.mu.Unlock()

	b.replays = nil
	b.store = nil
	b.released = true
}
