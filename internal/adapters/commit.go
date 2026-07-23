package adapters

import (
	"errors"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
	"go.etcd.io/bbolt"
	bbolterrors "go.etcd.io/bbolt/errors"
)

type preparedCommit struct {
	snapshot, allocator []byte
	intents             []preparedIntent
}
type preparedIntent struct{ key, value []byte }

func prepareCommit(req ports.CommitRequest) (preparedCommit, error) {
	if req.CandidateState.Snapshot == nil {
		return preparedCommit{}, corruptError()
	}
	snapshot, err := encodeSnapshot(req.CandidateState.Snapshot)
	if err != nil {
		return preparedCommit{}, err
	}
	allocator, err := encodeAllocatorNext(req.CandidateState.AllocatorNext)
	if err != nil {
		return preparedCommit{}, err
	}
	if len(req.Intents) > maxOutboxEntries {
		return preparedCommit{}, ports.NewError(ports.LimitExceeded, nil)
	}
	prepared := preparedCommit{snapshot: snapshot, allocator: allocator, intents: make([]preparedIntent, 0, len(req.Intents))}
	var previous domain.IntentID
	intentBytes := 0
	for index, intent := range req.Intents {
		value, e := encodeIntent(intent)
		if e != nil {
			return preparedCommit{}, e
		}
		id := intentIDOf(intent)
		if uint64(index) > uint64(^uint32(0)) || id.Revision != req.CandidateState.Snapshot.Revision() || id.Ordinal != uint32(index) {
			return preparedCommit{}, ports.NewError(ports.IntentCollision, nil)
		}
		if index > 0 && compareIntentID(id, previous) <= 0 {
			return preparedCommit{}, ports.NewError(ports.IntentCollision, nil)
		}
		key := encodeIntentID(id)
		intentBytes += len(key) + len(value)
		if !outboxWithinLimits(index+1, intentBytes) {
			return preparedCommit{}, ports.NewError(ports.LimitExceeded, nil)
		}
		prepared.intents = append(prepared.intents, preparedIntent{key, value})
		previous = id
	}
	return prepared, nil
}

func (s *boltSessionStore) Load() (ports.PersistedState, error) {
	var snapshot *domain.Snapshot
	var next uint64
	err := s.db.View(func(tx *bbolt.Tx) error { var e error; snapshot, next, e = validateTransaction(tx); return e })
	if err != nil {
		return ports.PersistedState{}, mapReadError(err)
	}
	return ports.PersistedState{Snapshot: snapshot, AllocatorNext: next}, nil
}

func (s *boltSessionStore) Commit(req ports.CommitRequest) error {
	prepared, err := prepareCommit(req)
	if err != nil {
		return err
	}
	var callbackErr error
	err = s.db.Update(func(tx *bbolt.Tx) error { callbackErr = s.commitTx(tx, req, prepared); return callbackErr })
	return mapCommitUpdateError(callbackErr, err)
}

func mapCommitUpdateError(callbackErr, updateErr error) error {
	if callbackErr != nil {
		if errors.Is(callbackErr, bbolterrors.ErrMaxSizeReached) {
			return ports.NewError(ports.LimitExceeded, callbackErr)
		}
		if ports.CodeOf(callbackErr) != "" {
			return callbackErr
		}
		return ports.NewError(ports.StorageIO, callbackErr)
	}
	if errors.Is(updateErr, bbolterrors.ErrMaxSizeReached) {
		return ports.NewError(ports.LimitExceeded, updateErr)
	}
	if updateErr != nil {
		return ports.NewError(ports.StorageCommitUncertain, updateErr)
	}
	return nil
}

func (s *boltSessionStore) commitTx(tx *bbolt.Tx, req ports.CommitRequest, prepared preparedCommit) error {
	snapshot, next, err := validateTransaction(tx)
	if err != nil {
		return corruptCause(err)
	}
	if snapshot.Revision() != req.BaseRevision || next != req.BaseAllocatorNext {
		return ports.NewError(ports.PersistedConflict, nil)
	}
	if req.BaseRevision == ^uint64(0) || req.CandidateState.Snapshot.Revision() != req.BaseRevision+1 {
		return corruptError()
	}
	outbox := tx.Bucket(bucketOutbox)
	meta := tx.Bucket(bucketMeta)
	state := tx.Bucket(bucketState)
	if outbox == nil || meta == nil || state == nil {
		return corruptError()
	}
	count, total := 0, 0
	cursor := outbox.Cursor()
	last, _ := cursor.Last()
	for k, v := cursor.First(); k != nil; k, v = cursor.Next() {
		count++
		total += len(k) + len(v)
	}
	for _, item := range prepared.intents {
		if last != nil && bytesCompare(item.key, last) <= 0 {
			return ports.NewError(ports.IntentCollision, nil)
		}
		if outbox.Get(item.key) != nil {
			return ports.NewError(ports.IntentCollision, nil)
		}
		count++
		total += len(item.key) + len(item.value)
		if !outboxWithinLimits(count, total) {
			return ports.NewError(ports.LimitExceeded, nil)
		}
		last = item.key
	}
	if err = state.Put(keySnapshot, prepared.snapshot); err != nil {
		return err
	}
	if err = meta.Put(keyAllocatorNext, prepared.allocator); err != nil {
		return err
	}
	for _, item := range prepared.intents {
		if err = outbox.Put(item.key, item.value); err != nil {
			return err
		}
	}
	_, _, err = validateTransaction(tx)
	return err
}

func outboxWithinLimits(count, totalBytes int) bool {
	return count <= maxOutboxEntries && totalBytes <= maxOutboxBytes
}

func bytesCompare(a, b []byte) int {
	for i := 0; i < len(a) && i < len(b); i++ {
		if a[i] < b[i] {
			return -1
		}
		if a[i] > b[i] {
			return 1
		}
	}
	if len(a) < len(b) {
		return -1
	}
	if len(a) > len(b) {
		return 1
	}
	return 0
}
