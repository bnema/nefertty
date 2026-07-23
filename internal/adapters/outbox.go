package adapters

import (
	"bytes"
	"errors"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
	"go.etcd.io/bbolt"
	bbolterrors "go.etcd.io/bbolt/errors"
)

var errAckAlreadyApplied = errors.New("ack already applied")

func (s *boltSessionStore) Head() (domain.PTYIntent, bool, error) {
	var key, value []byte
	err := s.db.View(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket(bucketOutbox)
		if bucket == nil {
			return corruptError()
		}
		k, v := bucket.Cursor().First()
		if k != nil {
			key = bytes.Clone(k)
			value = bytes.Clone(v)
		}
		return nil
	})
	if err != nil {
		return nil, false, mapReadError(err)
	}
	if key == nil {
		return nil, false, nil
	}
	intent, err := decodeIntent(key, value)
	if err != nil {
		return nil, false, err
	}
	return intent, true, nil
}

func (s *boltSessionStore) AckHead(id domain.IntentID) error {
	if id.Revision == 0 {
		return ports.NewError(ports.InvalidIntentID, nil)
	}
	var callbackErr error
	err := s.db.Update(func(tx *bbolt.Tx) error { callbackErr = s.ackHeadTx(tx, id); return callbackErr })
	if errors.Is(callbackErr, errAckAlreadyApplied) {
		return nil
	}
	return mapAckUpdateError(callbackErr, err)
}

func mapAckUpdateError(callbackErr, updateErr error) error {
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

func (s *boltSessionStore) ackHeadTx(tx *bbolt.Tx, id domain.IntentID) error {
	meta, outbox := tx.Bucket(bucketMeta), tx.Bucket(bucketOutbox)
	if meta == nil || outbox == nil {
		return corruptError()
	}
	if raw := meta.Get(keyAckWatermark); raw != nil {
		watermark, err := decodeAckWatermark(raw)
		if err != nil {
			return err
		}
		if compareIntentID(id, watermark) <= 0 {
			return errAckAlreadyApplied
		}
	}
	key, _ := outbox.Cursor().First()
	if key == nil || !bytes.Equal(key, encodeIntentID(id)) {
		return ports.NewError(ports.AckNotHead, nil)
	}
	if err := outbox.Delete(key); err != nil {
		return err
	}
	watermark, err := encodeAckWatermark(id)
	if err != nil {
		return err
	}
	if err = meta.Put(keyAckWatermark, watermark); err != nil {
		return err
	}
	_, _, err = validateTransaction(tx)
	return err
}
