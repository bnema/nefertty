package adapters

import (
	"bytes"
	"encoding/binary"
	"reflect"
	"testing"

	"github.com/bnema/nefertty/internal/domain"
)

func TestEnvelopeGolden(t *testing.T) {
	tests := []struct {
		name string
		kind codecKind
	}{
		{"schema", kindSchemaVersion}, {"allocator", kindAllocatorNext},
		{"watermark", kindAckWatermark}, {"snapshot", kindSnapshot},
		{"spawn", kindSpawnPTY}, {"terminate", kindTerminatePTY},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			payload := []byte{0xde, 0xad}
			got, err := encodeEnvelope(tt.kind, payload)
			if err != nil {
				t.Fatal(err)
			}
			want := testEnvelope(byte(tt.kind), payload)
			if !bytes.Equal(got, want) {
				t.Fatalf("envelope=%x want=%x", got, want)
			}
			decoded, err := decodeEnvelope(tt.kind, got)
			if err != nil || !bytes.Equal(decoded, payload) {
				t.Fatalf("payload=%x err=%v", decoded, err)
			}
		})
	}
}

func TestScalarCodec(t *testing.T) {
	tests := []struct {
		name   string
		encode func() ([]byte, error)
		check  func(*testing.T, []byte)
	}{
		{"schema", func() ([]byte, error) { return encodeSchemaVersion(1) }, func(t *testing.T, data []byte) {
			if !bytes.Equal(data, testEnvelope(1, []byte{0, 0, 0, 1})) {
				t.Fatalf("schema=%x", data)
			}
			value, err := decodeSchemaVersion(data)
			if err != nil || value != 1 {
				t.Fatalf("value=%d err=%v", value, err)
			}
		}},
		{"allocator", func() ([]byte, error) { return encodeAllocatorNext(0x0102030405060708) }, func(t *testing.T, data []byte) {
			if !bytes.Equal(data, testEnvelope(2, []byte{1, 2, 3, 4, 5, 6, 7, 8})) {
				t.Fatalf("allocator=%x", data)
			}
			value, err := decodeAllocatorNext(data)
			if err != nil || value != 0x0102030405060708 {
				t.Fatalf("value=%x err=%v", value, err)
			}
		}},
		{"watermark", func() ([]byte, error) { return encodeAckWatermark(domain.IntentID{Revision: 2, Ordinal: 3}) }, func(t *testing.T, data []byte) {
			if !bytes.Equal(data, testEnvelope(3, []byte{0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 3})) {
				t.Fatalf("watermark=%x", data)
			}
			value, err := decodeAckWatermark(data)
			if err != nil || value != (domain.IntentID{Revision: 2, Ordinal: 3}) {
				t.Fatalf("value=%#v err=%v", value, err)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			encoded, err := tt.encode()
			if err != nil {
				t.Fatal(err)
			}
			tt.check(t, encoded)
		})
	}
}

func TestIntentCodec(t *testing.T) {
	tests := []struct {
		name   string
		intent domain.PTYIntent
		kind   byte
	}{
		{"spawn", domain.SpawnPTY{ID: domain.IntentID{Revision: 2, Ordinal: 3}, LeafID: 4, PTYID: 5}, 5},
		{"terminate", domain.TerminatePTY{ID: domain.IntentID{Revision: 2, Ordinal: 3}, LeafID: 4, PTYID: 5}, 6},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			id := domain.IntentID{Revision: 2, Ordinal: 3}
			key := encodeIntentID(id)
			if !bytes.Equal(key, []byte{0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 3}) {
				t.Fatalf("key=%x", key)
			}
			payload := make([]byte, 28)
			copy(payload[:12], key)
			binary.BigEndian.PutUint64(payload[12:20], 4)
			binary.BigEndian.PutUint64(payload[20:28], 5)
			encoded, err := encodeIntent(tt.intent)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(encoded, testEnvelope(tt.kind, payload)) {
				t.Fatalf("intent=%x", encoded)
			}
			got, err := decodeIntent(key, encoded)
			if err != nil || !reflect.DeepEqual(got, tt.intent) {
				t.Fatalf("round trip=%#v err=%v", got, err)
			}
		})
	}
}

func TestSnapshotCodec(t *testing.T) {
	empty, err := domain.NewSnapshot(0, nil)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name     string
		snapshot *domain.Snapshot
		want     []byte
	}{
		{"empty", empty, testEnvelope(4, make([]byte, 12))},
		{"all fields and arbitrary bytes", fullTestSnapshot(t), testEnvelope(4, fullSnapshotGoldenPayload())},
		{"binding without fingerprint", func() *domain.Snapshot {
			s, buildErr := domain.NewSnapshot(1, []domain.Monitor{domain.NewMonitor(1, []domain.Screen{domain.NewScreen(2, nil, 0)}, 2, domain.NewOutputBindingHint(nil, ""))})
			if buildErr != nil {
				t.Fatal(buildErr)
			}
			return s
		}(), nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			first, err := encodeSnapshot(tt.snapshot)
			if err != nil {
				t.Fatal(err)
			}
			if tt.want != nil && !bytes.Equal(first, tt.want) {
				t.Fatalf("snapshot=%x want=%x", first, tt.want)
			}
			got, err := decodeSnapshot(first)
			if err != nil {
				t.Fatal(err)
			}
			second, err := encodeSnapshot(got)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(first, second) {
				t.Fatalf("non-deterministic\n%x\n%x", first, second)
			}
		})
	}
}

func fullSnapshotGoldenPayload() []byte {
	payload := appendU64Test(nil, 9)
	payload = appendU32Test(payload, 1)
	payload = appendU64Test(payload, 1)
	payload = appendU32Test(payload, 2)
	payload = appendU64Test(payload, 2)
	payload = append(payload, 1)
	payload = appendU32Test(payload, 3)
	payload = appendU64Test(payload, 3)
	payload = append(payload, 2, 1, 0x10, 0xe1)
	payload = appendU64Test(payload, 4)
	payload = append(payload, 1)
	payload = appendU64Test(payload, 5)
	payload = appendU64Test(payload, 6)
	payload = append(payload, 1)
	payload = appendU64Test(payload, 7)
	payload = appendU64Test(payload, 4)
	payload = appendU64Test(payload, 8)
	payload = append(payload, 0)
	payload = appendU64Test(payload, 0)
	payload = appendU64Test(payload, 2)
	payload = append(payload, 1, 1)
	payload = appendStringTest(payload, "mk\xff\x00")
	payload = appendStringTest(payload, "model")
	payload = appendStringTest(payload, "serial")
	return appendStringTest(payload, "conn")
}

func appendStringTest(out []byte, value string) []byte {
	out = appendU32Test(out, uint32(len(value)))
	return append(out, []byte(value)...)
}
