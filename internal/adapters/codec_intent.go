package adapters

import (
	"bytes"
	"encoding/binary"

	"github.com/bnema/nefertty/internal/domain"
)

const intentIDSize = 12

func encodeIntentID(id domain.IntentID) []byte {
	out := make([]byte, intentIDSize)
	binary.BigEndian.PutUint64(out[:8], id.Revision)
	binary.BigEndian.PutUint32(out[8:], id.Ordinal)
	return out
}

func decodeIntentID(data []byte) (domain.IntentID, error) {
	if len(data) != intentIDSize {
		return domain.IntentID{}, corruptError()
	}
	return domain.IntentID{Revision: binary.BigEndian.Uint64(data[:8]), Ordinal: binary.BigEndian.Uint32(data[8:])}, nil
}

func encodeIntent(intent domain.PTYIntent) ([]byte, error) {
	var kind codecKind
	var id domain.IntentID
	var leafID, ptyID domain.ObjectID
	switch value := intent.(type) {
	case domain.SpawnPTY:
		kind, id, leafID, ptyID = kindSpawnPTY, value.ID, value.LeafID, value.PTYID
	case domain.TerminatePTY:
		kind, id, leafID, ptyID = kindTerminatePTY, value.ID, value.LeafID, value.PTYID
	default:
		return nil, corruptError()
	}
	if id.Revision == 0 || !leafID.Valid() || !ptyID.Valid() {
		return nil, corruptError()
	}
	payload := make([]byte, 28)
	copy(payload[:intentIDSize], encodeIntentID(id))
	binary.BigEndian.PutUint64(payload[12:20], uint64(leafID))
	binary.BigEndian.PutUint64(payload[20:28], uint64(ptyID))
	return encodeEnvelope(kind, payload)
}

func decodeIntent(key, data []byte) (domain.PTYIntent, error) {
	if len(key) != intentIDSize || len(data) < envelopeHeaderSize+checksumSize {
		return nil, corruptError()
	}
	kind := codecKind(data[6])
	if kind != kindSpawnPTY && kind != kindTerminatePTY {
		return nil, corruptError()
	}
	payload, err := decodeEnvelope(kind, data)
	if err != nil {
		return nil, err
	}
	if len(payload) != 28 || !bytes.Equal(key, payload[:intentIDSize]) {
		return nil, corruptError()
	}
	id, err := decodeIntentID(payload[:intentIDSize])
	if err != nil || id.Revision == 0 {
		return nil, corruptError()
	}
	leafID := domain.ObjectID(binary.BigEndian.Uint64(payload[12:20]))
	ptyID := domain.ObjectID(binary.BigEndian.Uint64(payload[20:28]))
	if !leafID.Valid() || !ptyID.Valid() {
		return nil, corruptError()
	}
	if kind == kindSpawnPTY {
		return domain.SpawnPTY{ID: id, LeafID: leafID, PTYID: ptyID}, nil
	}
	return domain.TerminatePTY{ID: id, LeafID: leafID, PTYID: ptyID}, nil
}
