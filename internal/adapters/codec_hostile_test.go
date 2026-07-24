package adapters

import (
	"bytes"
	"encoding/binary"
	"math"
	"testing"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
)

func TestCodecWriterRejectsOversizedStringBeforeMutation(t *testing.T) {
	tests := []struct {
		name  string
		data  []byte
		value string
	}{
		{
			name:  "prefix and value exceed remaining payload",
			data:  bytes.Repeat([]byte{0xaa}, maxPayloadSize-5),
			value: "ab",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			writer := codecWriter{data: tt.data}
			before := append([]byte(nil), writer.data...)

			err := writer.string(tt.value)

			requirePersistenceCode(t, err, ports.LimitExceeded)
			if !bytes.Equal(writer.data, before) {
				t.Fatalf("writer mutated on rejected string: length=%d want=%d", len(writer.data), len(before))
			}
		})
	}
}

func TestCodecRejectsHostileInput(t *testing.T) {
	valid := testEnvelope(4, make([]byte, 12))
	tests := []struct {
		name  string
		input func() []byte
		code  ports.ErrorCode
	}{
		{"short envelope", func() []byte { return []byte("NFTY") }, ports.CorruptStore},
		{"bad magic", func() []byte { b := append([]byte(nil), valid...); b[0] = 'X'; return b }, ports.CorruptStore},
		{"unknown codec version", func() []byte {
			b := append([]byte(nil), valid...)
			binary.BigEndian.PutUint16(b[4:6], 2)
			return rewriteTestCRC(b)
		}, ports.UnknownVersion},
		{"wrong kind", func() []byte { b := append([]byte(nil), valid...); b[6] = 5; return rewriteTestCRC(b) }, ports.CorruptStore},
		{"nonzero flags", func() []byte { b := append([]byte(nil), valid...); b[7] = 1; return rewriteTestCRC(b) }, ports.CorruptStore},
		{"huge payload length", func() []byte {
			b := append([]byte(nil), valid...)
			binary.BigEndian.PutUint32(b[8:12], math.MaxUint32)
			return rewriteTestCRC(b)
		}, ports.CorruptStore},
		{"trailing byte", func() []byte { b := append([]byte(nil), valid...); return append(b, 0) }, ports.CorruptStore},
		{"bad checksum", func() []byte { b := append([]byte(nil), valid...); b[len(b)-1] ^= 1; return b }, ports.CorruptStore},
		{"oversized envelope", func() []byte { return make([]byte, maxSnapshotEnvelope+1) }, ports.LimitExceeded},
		{"allocation budget", func() []byte {
			const count = uint32(420_000)
			payload := make([]byte, 12+int(count)*21)
			binary.BigEndian.PutUint32(payload[8:12], count)
			return testEnvelope(4, payload)
		}, ports.LimitExceeded},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := decodeSnapshot(tt.input())
			requirePersistenceCode(t, err, tt.code)
		})
	}
}

func TestSnapshotRejectsCumulativeAllocationAboveLimit(t *testing.T) {
	tests := []struct {
		name    string
		payload func() []byte
	}{
		{
			name: "valid balanced tree exceeds cumulative allocation budget",
			payload: func() []byte {
				return balancedTreeSnapshotPayload(42_001)
			},
		},
		{
			name: "near-limit connector plus final snapshot clone exceeds budget",
			payload: func() []byte {
				return snapshotPayloadWithConnector(maxSnapshotEnvelope - 1_200)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := decodeSnapshot(testEnvelope(4, tt.payload()))
			requirePersistenceCode(t, err, ports.LimitExceeded)
		})
	}
}

func TestSnapshotRejectsInvalidGrammar(t *testing.T) {
	tests := []struct {
		name    string
		payload func() []byte
		code    ports.ErrorCode
	}{
		{"impossible monitor count", func() []byte { p := make([]byte, 12); binary.BigEndian.PutUint32(p[8:], math.MaxUint32); return p }, ports.CorruptStore},
		{"invalid binding presence", func() []byte { return snapshotPayloadWithTree(nil, 2) }, ports.CorruptStore},
		{"invalid tree presence", func() []byte { return snapshotPayloadWithTree([]byte{2}, 0) }, ports.CorruptStore},
		{"zero node count", func() []byte { return snapshotPayloadWithTree([]byte{1, 0, 0, 0, 0}, 0) }, ports.CorruptStore},
		{"unknown node kind", func() []byte { return snapshotPayloadWithTree(singleNodeBytes(3, 0, 0), 0) }, ports.CorruptStore},
		{"unknown axis", func() []byte { return snapshotPayloadWithTree(splitNodeBytes(2, 5000), 0) }, ports.CorruptStore},
		{"ratio zero", func() []byte { return snapshotPayloadWithTree(splitNodeBytes(0, 0), 0) }, ports.CorruptStore},
		{"ratio ten thousand", func() []byte { return snapshotPayloadWithTree(splitNodeBytes(0, 10000), 0) }, ports.CorruptStore},
		{"slots remain", func() []byte { return snapshotPayloadWithTree(splitNodeBytes(0, 5000), 0) }, ports.CorruptStore},
		{"slots exhausted early", func() []byte {
			tree := singleNodeBytes(1, 0, 3)
			binary.BigEndian.PutUint32(tree[1:5], 2)
			tree = append(tree, make([]byte, 17)...)
			return snapshotPayloadWithTree(tree, 0)
		}, ports.CorruptStore},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := decodeSnapshot(testEnvelope(4, tt.payload()))
			requirePersistenceCode(t, err, tt.code)
		})
	}
}

func TestTreeDepthLimits(t *testing.T) {
	tests := []struct {
		name  string
		depth int
		code  ports.ErrorCode
	}{
		{"accept ten thousand", 10_000, ""},
		{"refuse ten thousand one", 10_001, ports.LimitExceeded},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			snapshot := deepTestSnapshot(t, tt.depth)
			encoded, err := encodeSnapshot(snapshot)
			if tt.code != "" {
				requirePersistenceCode(t, err, tt.code)
				_, decodeErr := decodeSnapshot(testEnvelope(4, deepSnapshotPayload(tt.depth)))
				requirePersistenceCode(t, decodeErr, tt.code)
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if _, err = decodeSnapshot(encoded); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestIntentRejectsInvalidData(t *testing.T) {
	validIntent := domain.SpawnPTY{ID: domain.IntentID{Revision: 2, Ordinal: 3}, LeafID: 4, PTYID: 5}
	encoded, err := encodeIntent(validIntent)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name  string
		key   []byte
		value []byte
	}{
		{"short key", []byte{1}, encoded},
		{"key payload mismatch", encodeIntentID(domain.IntentID{Revision: 2, Ordinal: 4}), encoded},
		{"zero leaf", encodeIntentID(validIntent.ID), func() []byte {
			b := append([]byte(nil), encoded...)
			for i := 24; i < 32; i++ {
				b[i] = 0
			}
			return rewriteTestCRC(b)
		}()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := decodeIntent(tt.key, tt.value)
			requirePersistenceCode(t, err, ports.CorruptStore)
		})
	}
}

func balancedTreeSnapshotPayload(nodeCount int) []byte {
	const firstNodeID uint64 = 3
	tree := make([]byte, 1, 5+nodeCount*17)
	tree[0] = 1
	tree = appendU32Test(tree, uint32(nodeCount))
	pendingInternal := []int{(nodeCount - 1) / 2}
	nextID := firstNodeID
	var focus uint64
	for len(pendingInternal) != 0 {
		last := len(pendingInternal) - 1
		internal := pendingInternal[last]
		pendingInternal = pendingInternal[:last]
		tree = appendU64Test(tree, nextID)
		if internal > 0 {
			tree = append(tree, 2, 0, 0x13, 0x88)
			leftInternal := (internal - 1) / 2
			pendingInternal = append(pendingInternal, internal-1-leftInternal, leftInternal)
		} else {
			if focus == 0 {
				focus = nextID
			}
			tree = append(tree, 1)
			tree = appendU64Test(tree, nextID+uint64(nodeCount))
		}
		nextID++
	}
	payload := snapshotPayloadWithTree(tree, 0)
	focusOffset := 8 + 4 + 8 + 4 + 8 + len(tree)
	binary.BigEndian.PutUint64(payload[focusOffset:focusOffset+8], focus)
	return payload
}

func deepSnapshotPayload(depth int) []byte {
	tree := []byte{1}
	tree = appendU32Test(tree, uint32(depth*2-1))
	var next uint64 = 3
	for level := 1; level < depth; level++ {
		tree = appendU64Test(tree, next)
		tree = append(tree, 2, 0, 0x13, 0x88)
		next++
	}
	focus := next
	tree = appendU64Test(tree, next)
	tree = append(tree, 1)
	tree = appendU64Test(tree, next+1)
	next += 2
	for level := 1; level < depth; level++ {
		tree = appendU64Test(tree, next)
		tree = append(tree, 1)
		tree = appendU64Test(tree, next+1)
		next += 2
	}
	payload := snapshotPayloadWithTree(tree, 0)
	// The helper's focus field starts immediately after the tree.
	focusOffset := 8 + 4 + 8 + 4 + 8 + len(tree)
	binary.BigEndian.PutUint64(payload[focusOffset:focusOffset+8], focus)
	return payload
}

func snapshotPayloadWithConnector(connectorLength int) []byte {
	payload := snapshotPayloadWithTree(nil, 1)
	payload = append(payload, 0)
	payload = appendU32Test(payload, uint32(connectorLength))
	return append(payload, bytes.Repeat([]byte{'x'}, connectorLength)...)
}

func snapshotPayloadWithTree(tree []byte, bindingPresence byte) []byte {
	payload := make([]byte, 0, 64+len(tree))
	payload = appendU64Test(payload, 1)
	payload = appendU32Test(payload, 1)
	payload = appendU64Test(payload, 1)
	payload = appendU32Test(payload, 1)
	payload = appendU64Test(payload, 2)
	if tree == nil {
		payload = append(payload, 0)
	} else {
		payload = append(payload, tree...)
	}
	payload = appendU64Test(payload, 0)
	payload = appendU64Test(payload, 2)
	payload = append(payload, bindingPresence)
	return payload
}

func singleNodeBytes(kind byte, id, pty uint64) []byte {
	out := []byte{1, 0, 0, 0, 1}
	out = appendU64Test(out, id)
	out = append(out, kind)
	out = appendU64Test(out, pty)
	return out
}

func splitNodeBytes(axis byte, ratio uint16) []byte {
	out := []byte{1, 0, 0, 0, 1}
	out = appendU64Test(out, 3)
	out = append(out, 2, axis, byte(ratio>>8), byte(ratio))
	return out
}

func appendU32Test(out []byte, value uint32) []byte {
	var data [4]byte
	binary.BigEndian.PutUint32(data[:], value)
	return append(out, data[:]...)
}

func appendU64Test(out []byte, value uint64) []byte {
	var data [8]byte
	binary.BigEndian.PutUint64(data[:], value)
	return append(out, data[:]...)
}
