package adapters

import (
	"bytes"
	"errors"
	"math"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
	"go.etcd.io/bbolt"
)

const (
	maxOutboxEntries = 65_536
	maxOutboxBytes   = 16 << 20
)

var (
	bucketMeta       = []byte("meta")
	bucketState      = []byte("state")
	bucketOutbox     = []byte("outbox")
	keyFormatVersion = []byte("format_version")
	keyAllocatorNext = []byte("allocator_next")
	keyAckWatermark  = []byte("ack_watermark")
	keySnapshot      = []byte("snapshot")
)

func initialize(tx *bbolt.Tx) error {
	meta, err := tx.CreateBucket(bucketMeta)
	if err != nil {
		return err
	}
	state, err := tx.CreateBucket(bucketState)
	if err != nil {
		return err
	}
	if _, err = tx.CreateBucket(bucketOutbox); err != nil {
		return err
	}
	snapshot, err := domain.NewSnapshot(0, nil)
	if err != nil {
		return err
	}
	sv, err := encodeSchemaVersion(1)
	if err != nil {
		return err
	}
	av, err := encodeAllocatorNext(1)
	if err != nil {
		return err
	}
	snap, err := encodeSnapshot(snapshot)
	if err != nil {
		return err
	}
	if err = meta.Put(keyFormatVersion, sv); err != nil {
		return err
	}
	if err = meta.Put(keyAllocatorNext, av); err != nil {
		return err
	}
	return state.Put(keySnapshot, snap)
}

func (s *boltSessionStore) validateStartup() error {
	return mapReadError(s.db.View(func(tx *bbolt.Tx) error {
		var structuralErr error
		for checkErr := range tx.Check() {
			if structuralErr == nil && checkErr != nil {
				structuralErr = checkErr
			}
		}
		if structuralErr != nil {
			return ports.NewError(ports.CorruptStore, structuralErr)
		}
		_, _, err := validateTransaction(tx)
		return err
	}))
}

func validateTransaction(tx *bbolt.Tx) (*domain.Snapshot, uint64, error) {
	expected := map[string]bool{"meta": true, "state": true, "outbox": true}
	err := tx.ForEach(func(name []byte, b *bbolt.Bucket) error {
		if !expected[string(name)] || b == nil {
			return corruptError()
		}
		delete(expected, string(name))
		return nil
	})
	if err != nil || len(expected) != 0 {
		return nil, 0, corruptError()
	}
	meta, state, outbox := tx.Bucket(bucketMeta), tx.Bucket(bucketState), tx.Bucket(bucketOutbox)
	if meta == nil || state == nil || outbox == nil {
		return nil, 0, corruptError()
	}
	if err = validateKeys(meta, map[string]bool{"format_version": true, "allocator_next": true, "ack_watermark": true}, map[string]bool{"format_version": true, "allocator_next": true}); err != nil {
		return nil, 0, err
	}
	if err = validateKeys(state, map[string]bool{"snapshot": true}, map[string]bool{"snapshot": true}); err != nil {
		return nil, 0, err
	}
	if _, err = decodeSchemaVersion(meta.Get(keyFormatVersion)); err != nil {
		return nil, 0, err
	}
	next, err := decodeAllocatorNext(meta.Get(keyAllocatorNext))
	if err != nil {
		return nil, 0, err
	}
	snapshot, err := decodeSnapshot(state.Get(keySnapshot))
	if err != nil {
		return nil, 0, err
	}
	if next != 0 && next <= maxSnapshotID(snapshot) {
		return nil, 0, corruptError()
	}
	var watermark *domain.IntentID
	if raw := meta.Get(keyAckWatermark); raw != nil {
		id, e := decodeAckWatermark(raw)
		if e != nil {
			return nil, 0, e
		}
		watermark = &id
		if id.Revision > snapshot.Revision() {
			return nil, 0, corruptError()
		}
	}
	var previous *domain.IntentID
	count, total := 0, 0
	cursor := outbox.Cursor()
	for key, value := cursor.First(); key != nil; key, value = cursor.Next() {
		if value == nil {
			return nil, 0, corruptError()
		}
		count++
		total += len(key) + len(value)
		if count > maxOutboxEntries || total > maxOutboxBytes {
			return nil, 0, ports.NewError(ports.LimitExceeded, nil)
		}
		intent, e := decodeIntent(key, value)
		if e != nil {
			return nil, 0, e
		}
		id := intentIDOf(intent)
		if id.Revision > snapshot.Revision() || (watermark != nil && compareIntentID(id, *watermark) <= 0) {
			return nil, 0, corruptError()
		}
		if previous != nil && compareIntentID(id, *previous) <= 0 {
			return nil, 0, corruptError()
		}
		if previous != nil && id.Revision == previous.Revision && (previous.Ordinal == math.MaxUint32 || id.Ordinal != previous.Ordinal+1) {
			return nil, 0, corruptError()
		}
		if previous != nil && id.Revision != previous.Revision && id.Ordinal != 0 {
			return nil, 0, corruptError()
		}
		if previous == nil {
			if watermark != nil && id.Revision == watermark.Revision {
				if watermark.Ordinal == math.MaxUint32 || id.Ordinal != watermark.Ordinal+1 {
					return nil, 0, corruptError()
				}
			} else if id.Ordinal != 0 {
				return nil, 0, corruptError()
			}
		}
		copied := id
		previous = &copied
	}
	if watermark != nil && previous == nil && watermark.Revision > snapshot.Revision() {
		return nil, 0, corruptError()
	}
	return snapshot, next, nil
}

func validateKeys(bucket *bbolt.Bucket, allowed, required map[string]bool) error {
	seen := map[string]bool{}
	err := bucket.ForEach(func(k, v []byte) error {
		if v == nil || !allowed[string(k)] {
			return corruptError()
		}
		seen[string(k)] = true
		return nil
	})
	if err != nil {
		return err
	}
	for k := range required {
		if !seen[k] {
			return corruptError()
		}
	}
	return nil
}
func maxSnapshotID(snapshot *domain.Snapshot) uint64 {
	var max uint64
	for _, m := range snapshot.Monitors() {
		max = max64(max, uint64(m.ID()))
		for _, s := range m.Screens() {
			max = max64(max, uint64(s.ID()))
			stack := []*domain.LayoutNode{s.Root()}
			for len(stack) > 0 {
				n := stack[len(stack)-1]
				stack = stack[:len(stack)-1]
				if n == nil {
					continue
				}
				max = max64(max, uint64(n.ID()))
				if n.IsShell() {
					max = max64(max, uint64(n.PTY()))
				} else {
					a, b := n.Children()
					stack = append(stack, a, b)
				}
			}
		}
	}
	return max
}
func max64(a, b uint64) uint64 {
	if b > a {
		return b
	}
	return a
}
func intentIDOf(intent domain.PTYIntent) domain.IntentID {
	switch v := intent.(type) {
	case domain.SpawnPTY:
		return v.ID
	case domain.TerminatePTY:
		return v.ID
	}
	return domain.IntentID{}
}
func compareIntentID(a, b domain.IntentID) int {
	return bytes.Compare(encodeIntentID(a), encodeIntentID(b))
}
func corruptCause(err error) error {
	if err == nil {
		return corruptError()
	}
	var pe *ports.PersistenceError
	if errors.As(err, &pe) {
		return err
	}
	return ports.NewError(ports.CorruptStore, err)
}
