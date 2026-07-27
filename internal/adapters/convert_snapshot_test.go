package adapters

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/bnema/nefertty/internal/adapters/sessionproto"
	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestConvertSnapshot(t *testing.T) {
	tests := []struct {
		name string
		run  func(*testing.T)
	}{
		{name: "full snapshot round trips independently", run: testSnapshotRoundTrip},
		{name: "empty and deep snapshots round trip", run: testSnapshotBoundaries},
		{name: "invalid protobuf snapshots are rejected", run: testInvalidProtoSnapshots},
		{name: "snapshot wire bound is enforced", run: testSnapshotWireBound},
		{name: "frames fit their envelopes and reconstruct in order", run: testSnapshotFrames},
		{name: "frame digest length and order are validated", run: testInvalidSnapshotFrames},
		{name: "snapshot assembly grows only with received chunks", run: testSnapshotAssemblerAllocation},
		{name: "snapshot assembly releases malformed data", run: testSnapshotAssemblerReleasesErrors},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			test.run(t)
		})
	}
}

func testSnapshotRoundTrip(t *testing.T) {
	want := fullTestSnapshot(t)
	wire, err := snapshotToProto(want)
	if err != nil {
		t.Fatalf("snapshotToProto() error = %v", err)
	}
	if _, err := proto.Marshal(wire); err != nil {
		t.Fatalf("snapshot protobuf is not wire-encodable: %v", err)
	}
	unknown := protowire.AppendTag(nil, 99, protowire.VarintType)
	unknown = protowire.AppendVarint(unknown, 42)
	wire.ProtoReflect().SetUnknown(unknown)
	got, err := snapshotFromProto(wire)
	if err != nil {
		t.Fatalf("snapshotFromProto() error = %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("snapshot round trip mismatch\ngot:  %#v\nwant: %#v", got, want)
	}
	wire.Monitors[0].Id = 999
	if got.Monitors()[0].ID() != want.Monitors()[0].ID() {
		t.Fatal("protobuf mutation changed reconstructed domain snapshot")
	}
}

func testSnapshotBoundaries(t *testing.T) {
	empty, err := domain.NewSnapshot(0, nil)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name     string
		snapshot *domain.Snapshot
	}{
		{name: "empty", snapshot: empty},
		{name: "persistence depth boundary", snapshot: deepTestSnapshot(t, maxTreeDepth)},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			wire, err := snapshotToProto(test.snapshot)
			if err != nil {
				t.Fatalf("snapshotToProto() error = %v", err)
			}
			got, err := snapshotFromProto(wire)
			if err != nil {
				t.Fatalf("snapshotFromProto() error = %v", err)
			}
			if !reflect.DeepEqual(got, test.snapshot) {
				t.Fatal("snapshot round trip mismatch")
			}
			frames, err := snapshotFrames(test.snapshot)
			if err != nil {
				t.Fatalf("snapshotFrames() error = %v", err)
			}
			got, err = snapshotFromFrames(frames)
			if err != nil {
				t.Fatalf("snapshotFromFrames() error = %v; cause = %v", err, errors.Unwrap(err))
			}
			if !reflect.DeepEqual(got, test.snapshot) {
				t.Fatal("framed snapshot round trip mismatch")
			}
		})
	}
	t.Run("depth above persistence boundary", func(t *testing.T) {
		_, err := snapshotToProto(deepTestSnapshot(t, maxTreeDepth+1))
		if got := ports.RuntimeCodeOf(err); got != ports.RuntimeOverflow {
			t.Fatalf("snapshotToProto() code = %v, want %v; error = %v", got, ports.RuntimeOverflow, err)
		}
	})
}

func testInvalidProtoSnapshots(t *testing.T) {
	cases := []struct {
		name     string
		snapshot *sessionproto.Snapshot
	}{
		{name: "nil"},
		{name: "nil monitor", snapshot: &sessionproto.Snapshot{Monitors: []*sessionproto.Monitor{nil}}},
		{name: "nil screen", snapshot: &sessionproto.Snapshot{Monitors: []*sessionproto.Monitor{{Id: 1, ActiveScreenId: 2, Screens: []*sessionproto.Screen{nil}}}}},
		{name: "layout node without kind", snapshot: protocolSnapshotWithRoot(&sessionproto.LayoutNode{Id: 3})},
		{name: "shell with zero pty", snapshot: protocolSnapshotWithRoot(&sessionproto.LayoutNode{Id: 3, Node: &sessionproto.LayoutNode_Shell{Shell: &sessionproto.ShellNode{}}})},
		{name: "split with missing child", snapshot: protocolSnapshotWithRoot(&sessionproto.LayoutNode{Id: 3, Node: &sessionproto.LayoutNode_Split{Split: &sessionproto.SplitNode{Axis: sessionproto.PlacementAxis_PLACEMENT_AXIS_HORIZONTAL, RatioTenThousandths: 5000}}})},
		{name: "split with invalid axis", snapshot: protocolSnapshotWithRoot(&sessionproto.LayoutNode{Id: 3, Node: &sessionproto.LayoutNode_Split{Split: &sessionproto.SplitNode{Axis: 99, RatioTenThousandths: 5000, First: protocolShell(4, 5), Second: protocolShell(6, 7)}}})},
		{name: "split with invalid ratio", snapshot: protocolSnapshotWithRoot(&sessionproto.LayoutNode{Id: 3, Node: &sessionproto.LayoutNode_Split{Split: &sessionproto.SplitNode{Axis: sessionproto.PlacementAxis_PLACEMENT_AXIS_VERTICAL, RatioTenThousandths: 10000, First: protocolShell(4, 5), Second: protocolShell(6, 7)}}})},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			_, err := snapshotFromProto(test.snapshot)
			if ports.RuntimeCodeOf(err) != ports.ProtocolViolation {
				t.Fatalf("snapshotFromProto() code = %v, want %v; error = %v", ports.RuntimeCodeOf(err), ports.ProtocolViolation, err)
			}
		})
	}
}

func testSnapshotWireBound(t *testing.T) {
	cases := []struct {
		name     string
		size     int
		wantCode ports.RuntimeErrorCode
	}{
		{name: "exact", size: ports.MaxSnapshotWireBytes},
		{name: "plus one", size: ports.MaxSnapshotWireBytes + 1, wantCode: ports.RuntimeOverflow},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			wire := snapshotProtoWithWireSize(t, test.size)
			snapshot, err := snapshotFromProto(wire)
			if got := ports.RuntimeCodeOf(err); got != test.wantCode {
				t.Fatalf("snapshotFromProto() code = %v, want %v; error = %v", got, test.wantCode, err)
			}
			if err != nil {
				return
			}
			roundTrip, err := snapshotToProto(snapshot)
			if err != nil {
				t.Fatalf("snapshotToProto() boundary error = %v", err)
			}
			if !proto.Equal(roundTrip, wire) {
				t.Fatal("snapshot wire boundary did not round trip")
			}
		})
	}
	t.Run("domain snapshot above wire bound", func(t *testing.T) {
		snapshot := snapshotWithConnector(t, strings.Repeat("x", ports.MaxSnapshotWireBytes))
		_, err := snapshotToProto(snapshot)
		if got := ports.RuntimeCodeOf(err); got != ports.RuntimeOverflow {
			t.Fatalf("snapshotToProto() code = %v, want %v; error = %v", got, ports.RuntimeOverflow, err)
		}
	})
}

func testSnapshotFrames(t *testing.T) {
	want := snapshotWithConnector(t, strings.Repeat("x", 2*ports.MaxFrameBytes))
	frames, err := snapshotFrames(want)
	if err != nil {
		t.Fatalf("snapshotFrames() error = %v", err)
	}
	if len(frames) < 5 {
		t.Fatalf("frame count = %d, want begin, multiple chunks, end", len(frames))
	}
	totalBytes := frames[0].GetSnapshotBegin().TotalBytes
	var nextOffset uint64
	for index, frame := range frames {
		if size := proto.Size(frame); size > ports.MaxFrameBytes {
			t.Fatalf("frame %d size = %d, limit = %d", index, size, ports.MaxFrameBytes)
		}
		chunk := frame.GetSnapshotChunk()
		if chunk == nil {
			continue
		}
		if chunk.Offset != nextOffset {
			t.Fatalf("chunk %d offset = %d, want %d", index, chunk.Offset, nextOffset)
		}
		if len(chunk.Data) >= ports.MaxFrameBytes {
			t.Fatalf("chunk %d payload = %d, must leave room for envelope", index, len(chunk.Data))
		}
		nextOffset += uint64(len(chunk.Data))
		if nextOffset < totalBytes {
			larger := snapshotChunkEnvelope(chunk.Offset, append(append([]byte(nil), chunk.Data...), 0))
			if proto.Size(larger) <= ports.MaxFrameBytes {
				t.Fatalf("chunk %d did not use maximal envelope-aware payload", index)
			}
		}
	}
	probe := make([]byte, ports.MaxFrameBytes)
	probeSize, err := fitSnapshotChunk(probe, func(data []byte) *sessionproto.ServerEnvelope {
		return snapshotChunkEnvelope(^uint64(0), data)
	})
	if err != nil {
		t.Fatalf("fitSnapshotChunk() maximal offset error = %v", err)
	}
	if proto.Size(snapshotChunkEnvelope(^uint64(0), probe[:probeSize])) > ports.MaxFrameBytes {
		t.Fatal("maximal offset chunk exceeds frame bound")
	}
	if proto.Size(snapshotChunkEnvelope(^uint64(0), probe[:probeSize+1])) <= ports.MaxFrameBytes {
		t.Fatal("maximal offset chunk was not fitted to the full envelope")
	}

	got, err := snapshotFromFrames(frames)
	if err != nil {
		t.Fatalf("snapshotFromFrames() error = %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatal("framed snapshot round trip mismatch")
	}
}

func testSnapshotAssemblerAllocation(t *testing.T) {
	tests := []struct {
		name       string
		totalBytes uint64
		chunkBytes int
	}{
		{name: "maximum declaration starts empty", totalBytes: ports.MaxSnapshotWireBytes},
		{name: "maximum declaration grows by a small received chunk", totalBytes: ports.MaxSnapshotWireBytes, chunkBytes: 1024},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assembler, err := newSnapshotAssembler(&sessionproto.SnapshotBegin{
				Revision:   1,
				TotalBytes: tt.totalBytes,
				Sha256:     make([]byte, 32),
			})
			if err != nil {
				t.Fatalf("newSnapshotAssembler() error = %v", err)
			}
			if capacity := cap(assembler.data); capacity != 0 {
				t.Fatalf("initial assembler capacity = %d, want 0 for declared total %d", capacity, tt.totalBytes)
			}
			if tt.chunkBytes == 0 {
				return
			}
			if err := assembler.Add(&sessionproto.SnapshotChunk{Data: make([]byte, tt.chunkBytes)}); err != nil {
				t.Fatalf("Add() error = %v", err)
			}
			if len(assembler.data) != tt.chunkBytes || cap(assembler.data) >= int(tt.totalBytes) {
				t.Fatalf("assembler len/cap = %d/%d after %d received bytes; declared total = %d", len(assembler.data), cap(assembler.data), tt.chunkBytes, tt.totalBytes)
			}
		})
	}
}

func testSnapshotAssemblerReleasesErrors(t *testing.T) {
	tests := []struct {
		name string
		run  func(*snapshotAssembler) error
	}{
		{
			name: "out of order chunk",
			run: func(assembler *snapshotAssembler) error {
				if err := assembler.Add(&sessionproto.SnapshotChunk{Offset: 0, Data: []byte("a")}); err != nil {
					return err
				}
				return assembler.Add(&sessionproto.SnapshotChunk{Offset: 2, Data: []byte("b")})
			},
		},
		{
			name: "chunk exceeds remaining total",
			run: func(assembler *snapshotAssembler) error {
				if err := assembler.Add(&sessionproto.SnapshotChunk{Offset: 0, Data: []byte("a")}); err != nil {
					return err
				}
				return assembler.Add(&sessionproto.SnapshotChunk{Offset: 1, Data: []byte("bc")})
			},
		},
		{
			name: "incomplete end",
			run: func(assembler *snapshotAssembler) error {
				if err := assembler.Add(&sessionproto.SnapshotChunk{Offset: 0, Data: []byte("a")}); err != nil {
					return err
				}
				_, err := assembler.Finish(&sessionproto.SnapshotEnd{})
				return err
			},
		},
		{
			name: "digest mismatch",
			run: func(assembler *snapshotAssembler) error {
				if err := assembler.Add(&sessionproto.SnapshotChunk{Offset: 0, Data: []byte("ab")}); err != nil {
					return err
				}
				_, err := assembler.Finish(&sessionproto.SnapshotEnd{})
				return err
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assembler, err := newSnapshotAssembler(&sessionproto.SnapshotBegin{
				Revision:   1,
				TotalBytes: 2,
				Sha256:     make([]byte, 32),
			})
			if err != nil {
				t.Fatalf("newSnapshotAssembler() error = %v", err)
			}
			if err := tt.run(assembler); ports.RuntimeCodeOf(err) != ports.ProtocolViolation {
				t.Fatalf("assembly error code = %v, want %v (err=%v)", ports.RuntimeCodeOf(err), ports.ProtocolViolation, err)
			}
			if assembler.data != nil {
				t.Fatalf("malformed assembler retained %d bytes with capacity %d", len(assembler.data), cap(assembler.data))
			}
		})
	}
}

func testInvalidSnapshotFrames(t *testing.T) {
	valid, err := snapshotFrames(snapshotWithConnector(t, strings.Repeat("x", 2*ports.MaxFrameBytes)))
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name   string
		mutate func([]*sessionproto.ServerEnvelope) []*sessionproto.ServerEnvelope
	}{
		{name: "digest mismatch", mutate: func(frames []*sessionproto.ServerEnvelope) []*sessionproto.ServerEnvelope {
			frames[0].GetSnapshotBegin().Sha256[0] ^= 0xff
			return frames
		}},
		{name: "wrong digest length", mutate: func(frames []*sessionproto.ServerEnvelope) []*sessionproto.ServerEnvelope {
			frames[0].GetSnapshotBegin().Sha256 = frames[0].GetSnapshotBegin().Sha256[:31]
			return frames
		}},
		{name: "total above limit", mutate: func(frames []*sessionproto.ServerEnvelope) []*sessionproto.ServerEnvelope {
			frames[0].GetSnapshotBegin().TotalBytes = ports.MaxSnapshotWireBytes + 1
			return frames[:1]
		}},
		{name: "missing chunk", mutate: func(frames []*sessionproto.ServerEnvelope) []*sessionproto.ServerEnvelope {
			return append(frames[:2], frames[3:]...)
		}},
		{name: "reordered chunks", mutate: func(frames []*sessionproto.ServerEnvelope) []*sessionproto.ServerEnvelope {
			frames[1], frames[2] = frames[2], frames[1]
			return frames
		}},
		{name: "duplicated chunk", mutate: func(frames []*sessionproto.ServerEnvelope) []*sessionproto.ServerEnvelope {
			return append(frames[:2], append([]*sessionproto.ServerEnvelope{frames[1]}, frames[2:]...)...)
		}},
		{name: "revision mismatch", mutate: func(frames []*sessionproto.ServerEnvelope) []*sessionproto.ServerEnvelope {
			frames[0].GetSnapshotBegin().Revision++
			return frames
		}},
		{name: "trailing frame", mutate: func(frames []*sessionproto.ServerEnvelope) []*sessionproto.ServerEnvelope {
			return append(frames, proto.Clone(frames[len(frames)-1]).(*sessionproto.ServerEnvelope))
		}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			frames := cloneSnapshotFrames(valid)
			_, err := snapshotFromFrames(test.mutate(frames))
			code := ports.RuntimeCodeOf(err)
			if code != ports.ProtocolViolation && code != ports.RuntimeOverflow {
				t.Fatalf("snapshotFromFrames() code = %v, want protocol violation or overflow; error = %v", code, err)
			}
		})
	}
}

func protocolSnapshotWithRoot(root *sessionproto.LayoutNode) *sessionproto.Snapshot {
	return &sessionproto.Snapshot{Revision: 1, Monitors: []*sessionproto.Monitor{{
		Id: 1, ActiveScreenId: 2, Screens: []*sessionproto.Screen{{Id: 2, Root: root, FocusId: 3}},
	}}}
}

func protocolShell(id, ptyID uint64) *sessionproto.LayoutNode {
	return &sessionproto.LayoutNode{Id: id, Node: &sessionproto.LayoutNode_Shell{Shell: &sessionproto.ShellNode{PtyId: ptyID}}}
}

func snapshotWithConnector(t *testing.T, connector string) *domain.Snapshot {
	t.Helper()
	snapshot, err := domain.NewSnapshot(1, []domain.Monitor{
		domain.NewMonitor(1, []domain.Screen{domain.NewScreen(2, domain.NewShellNode(3, 4), 3)}, 2, domain.NewOutputBindingHint(nil, connector)),
	})
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func snapshotProtoWithWireSize(t *testing.T, target int) *sessionproto.Snapshot {
	t.Helper()
	dataSize := target
	for range 8 {
		candidate := &sessionproto.Snapshot{Revision: 1, Monitors: []*sessionproto.Monitor{{
			Id: 1, ActiveScreenId: 2, Screens: []*sessionproto.Screen{{Id: 2, Root: protocolShell(3, 4), FocusId: 3}},
			OutputBindingHint: &sessionproto.OutputBindingHint{Connector: []byte(strings.Repeat("x", dataSize))},
		}}}
		size := proto.Size(candidate)
		if size == target {
			return candidate
		}
		dataSize += target - size
		if dataSize < 0 {
			break
		}
	}
	t.Fatalf("could not construct snapshot protobuf of size %d", target)
	return nil
}

func cloneSnapshotFrames(frames []*sessionproto.ServerEnvelope) []*sessionproto.ServerEnvelope {
	cloned := make([]*sessionproto.ServerEnvelope, len(frames))
	for index, frame := range frames {
		cloned[index] = proto.Clone(frame).(*sessionproto.ServerEnvelope)
	}
	return cloned
}
