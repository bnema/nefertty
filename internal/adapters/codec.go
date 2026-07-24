package adapters

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"math"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
)

const (
	codecVersion        uint16 = 1
	maxSnapshotEnvelope        = 16 << 20
	envelopeHeaderSize         = 12
	checksumSize               = 4
	maxPayloadSize             = maxSnapshotEnvelope - envelopeHeaderSize - checksumSize
	maxTreeDepth               = 10_000

	// Decoder charges are cumulative and deliberately conservative for the
	// current 64-bit domain representation. Each charge covers all allocations
	// caused by one grammar item, including allocations deferred until
	// domain.NewSnapshot validates and clones the decoded candidate. The tree
	// charge is kept as named parts so both temporary slices and both generations
	// of domain nodes remain visible in the bound.
	snapshotAllocationBytes = 256 // candidate/final Snapshot and fixed validation state
	monitorAllocationBytes  = 256 // decode/final slices and validation map storage
	screenAllocationBytes   = 256 // decode, NewMonitor, final-clone slices and maps

	decodedNodeDescriptorBytes = 64
	depthStackNodeBytes        = 16
	builtStackNodeBytes        = 16
	decodedDomainNodeBytes     = 112
	validationNodeBytes        = 360
	clonedDomainNodeBytes      = 232
	treeNodeAllocationBytes    = decodedNodeDescriptorBytes + depthStackNodeBytes + builtStackNodeBytes +
		decodedDomainNodeBytes + validationNodeBytes + clonedDomainNodeBytes

	bindingAllocationBytes     = 512 // constructor copies and final-clone values
	fingerprintAllocationBytes = 512 // constructor copies and final-clone values
	// String backing bytes are charged separately by codecReader.string. No
	// decoder allocation may be added without extending this accounting table.
)

var (
	codecMagic = [4]byte{'N', 'F', 'T', 'Y'}
	crcTable   = crc32.MakeTable(crc32.Castagnoli)
)

type codecKind uint8

const (
	kindSchemaVersion codecKind = iota + 1
	kindAllocatorNext
	kindAckWatermark
	kindSnapshot
	kindSpawnPTY
	kindTerminatePTY
)

func validKind(kind codecKind) bool { return kind >= kindSchemaVersion && kind <= kindTerminatePTY }

func encodeEnvelope(kind codecKind, payload []byte) ([]byte, error) {
	if !validKind(kind) {
		return nil, corruptError()
	}
	if len(payload) > maxPayloadSize {
		return nil, ports.NewError(ports.LimitExceeded, nil)
	}
	out := make([]byte, envelopeHeaderSize+len(payload)+checksumSize)
	copy(out[:4], codecMagic[:])
	binary.BigEndian.PutUint16(out[4:6], codecVersion)
	out[6] = byte(kind)
	binary.BigEndian.PutUint32(out[8:12], uint32(len(payload)))
	copy(out[12:], payload)
	binary.BigEndian.PutUint32(out[len(out)-checksumSize:], crc32.Checksum(out[:len(out)-checksumSize], crcTable))
	return out, nil
}

func decodeEnvelope(expected codecKind, data []byte) ([]byte, error) {
	if len(data) > maxSnapshotEnvelope {
		return nil, ports.NewError(ports.LimitExceeded, nil)
	}
	if len(data) < envelopeHeaderSize+checksumSize {
		return nil, corruptError()
	}
	if !bytes.Equal(data[:4], codecMagic[:]) {
		return nil, corruptError()
	}
	if binary.BigEndian.Uint16(data[4:6]) != codecVersion {
		return nil, ports.NewError(ports.UnknownVersion, nil)
	}
	if codecKind(data[6]) != expected || !validKind(expected) || data[7] != 0 {
		return nil, corruptError()
	}
	payloadLength := binary.BigEndian.Uint32(data[8:12])
	if uint64(payloadLength) != uint64(len(data)-envelopeHeaderSize-checksumSize) {
		return nil, corruptError()
	}
	checksumOffset := len(data) - checksumSize
	if binary.BigEndian.Uint32(data[checksumOffset:]) != crc32.Checksum(data[:checksumOffset], crcTable) {
		return nil, corruptError()
	}
	return data[envelopeHeaderSize:checksumOffset], nil
}

func encodeSchemaVersion(version uint32) ([]byte, error) {
	if version != 1 {
		return nil, ports.NewError(ports.UnknownVersion, nil)
	}
	var payload [4]byte
	binary.BigEndian.PutUint32(payload[:], version)
	return encodeEnvelope(kindSchemaVersion, payload[:])
}

func decodeSchemaVersion(data []byte) (uint32, error) {
	payload, err := decodeEnvelope(kindSchemaVersion, data)
	if err != nil {
		return 0, err
	}
	if len(payload) != 4 {
		return 0, corruptError()
	}
	version := binary.BigEndian.Uint32(payload)
	if version != 1 {
		return 0, ports.NewError(ports.UnknownVersion, nil)
	}
	return version, nil
}

func encodeAllocatorNext(next uint64) ([]byte, error) {
	var payload [8]byte
	binary.BigEndian.PutUint64(payload[:], next)
	return encodeEnvelope(kindAllocatorNext, payload[:])
}

func decodeAllocatorNext(data []byte) (uint64, error) {
	payload, err := decodeEnvelope(kindAllocatorNext, data)
	if err != nil {
		return 0, err
	}
	if len(payload) != 8 {
		return 0, corruptError()
	}
	return binary.BigEndian.Uint64(payload), nil
}

func encodeAckWatermark(id domain.IntentID) ([]byte, error) {
	if id.Revision == 0 {
		return nil, ports.NewError(ports.InvalidIntentID, nil)
	}
	return encodeEnvelope(kindAckWatermark, encodeIntentID(id))
}

func decodeAckWatermark(data []byte) (domain.IntentID, error) {
	payload, err := decodeEnvelope(kindAckWatermark, data)
	if err != nil {
		return domain.IntentID{}, err
	}
	id, err := decodeIntentID(payload)
	if err != nil || id.Revision == 0 {
		return domain.IntentID{}, corruptError()
	}
	return id, nil
}

type codecWriter struct{ data []byte }

func (w *codecWriter) append(data ...byte) error {
	if len(data) > maxPayloadSize-len(w.data) {
		return ports.NewError(ports.LimitExceeded, nil)
	}
	w.data = append(w.data, data...)
	return nil
}
func (w *codecWriter) u8(v uint8) error { return w.append(v) }
func (w *codecWriter) u16(v uint16) error {
	var b [2]byte
	binary.BigEndian.PutUint16(b[:], v)
	return w.append(b[:]...)
}
func (w *codecWriter) u32(v uint32) error {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], v)
	return w.append(b[:]...)
}
func (w *codecWriter) u64(v uint64) error {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], v)
	return w.append(b[:]...)
}
func (w *codecWriter) string(v string) error {
	if uint64(len(v)) > math.MaxUint32 ||
		len(w.data) > maxPayloadSize || uint64(len(v))+4 > uint64(maxPayloadSize-len(w.data)) {
		return ports.NewError(ports.LimitExceeded, nil)
	}
	var length [4]byte
	binary.BigEndian.PutUint32(length[:], uint32(len(v)))
	w.data = append(w.data, length[:]...)
	w.data = append(w.data, v...)
	return nil
}

type codecReader struct {
	data      []byte
	offset    int
	allocated uint64
}

func (r *codecReader) remaining() int { return len(r.data) - r.offset }
func (r *codecReader) take(size int) ([]byte, error) {
	if size < 0 || size > r.remaining() {
		return nil, corruptError()
	}
	value := r.data[r.offset : r.offset+size]
	r.offset += size
	return value, nil
}
func (r *codecReader) u8() (uint8, error) {
	b, err := r.take(1)
	if err != nil {
		return 0, err
	}
	return b[0], nil
}
func (r *codecReader) u16() (uint16, error) {
	b, err := r.take(2)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint16(b), nil
}
func (r *codecReader) u32() (uint32, error) {
	b, err := r.take(4)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint32(b), nil
}
func (r *codecReader) u64() (uint64, error) {
	b, err := r.take(8)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint64(b), nil
}
func (r *codecReader) reserve(count uint32, elementSize uint64) error {
	amount := uint64(count) * elementSize
	if elementSize != 0 && amount/elementSize != uint64(count) {
		return ports.NewError(ports.LimitExceeded, nil)
	}
	return r.reserveBytes(amount)
}
func (r *codecReader) reserveBytes(amount uint64) error {
	if amount > maxSnapshotEnvelope-r.allocated {
		return ports.NewError(ports.LimitExceeded, nil)
	}
	r.allocated += amount
	return nil
}
func (r *codecReader) count(minimumBytes int, elementSize uint64) (uint32, error) {
	count, err := r.u32()
	if err != nil {
		return 0, err
	}
	if minimumBytes > 0 && uint64(count) > uint64(r.remaining()/minimumBytes) {
		return 0, corruptError()
	}
	if uint64(count) > uint64(math.MaxInt) {
		return 0, ports.NewError(ports.LimitExceeded, nil)
	}
	if err := r.reserve(count, elementSize); err != nil {
		return 0, err
	}
	return count, nil
}
func (r *codecReader) string() (string, error) {
	length, err := r.u32()
	if err != nil {
		return "", err
	}
	if uint64(length) > uint64(r.remaining()) {
		return "", corruptError()
	}
	if err := r.reserve(length, 1); err != nil {
		return "", err
	}
	value, err := r.take(int(length))
	if err != nil {
		return "", err
	}
	return string(value), nil
}
func (r *codecReader) done() bool { return r.offset == len(r.data) }

func corruptError() error { return ports.NewError(ports.CorruptStore, nil) }
