package sessionproto

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/bnema/nefertty/internal/ports"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestFraming(t *testing.T) {
	tests := []struct {
		name string
		run  func(*testing.T)
	}{
		{
			name: "round trip preserves unknown fields",
			run: func(t *testing.T) {
				message := &ClientEnvelope{
					RequestId: 7,
					Body: &ClientEnvelope_Hello{Hello: &Hello{
						ProtocolMajor: 1,
						ClientNonce:   []byte("nonce"),
					}},
				}
				unknown := protowire.AppendTag(nil, 99, protowire.BytesType)
				unknown = protowire.AppendBytes(unknown, []byte("future"))
				message.ProtoReflect().SetUnknown(unknown)

				var wire bytes.Buffer
				if err := Write(&wire, message); err != nil {
					t.Fatalf("Write() error = %v", err)
				}
				var decoded ClientEnvelope
				if err := NewReader(&wire).Read(&decoded); err != nil {
					t.Fatalf("Read() error = %v", err)
				}
				if !proto.Equal(&decoded, message) {
					t.Fatalf("decoded = %v, want %v", &decoded, message)
				}
			},
		},
		{
			name: "hostile prefixes and payloads are rejected",
			run: func(t *testing.T) {
				oversized := protowire.AppendVarint(nil, MaxFrameBytes+1)
				tenByteCanonical := append(bytes.Repeat([]byte{0xff}, 9), 0x01)
				cases := []struct {
					name string
					wire []byte
				}{
					{name: "empty frame", wire: []byte{0x00}},
					{name: "noncanonical zero", wire: []byte{0x80, 0x00}},
					{name: "noncanonical one", wire: []byte{0x81, 0x00, 0x00}},
					{name: "truncated prefix", wire: []byte{0x80}},
					{name: "unterminated ten byte prefix", wire: bytes.Repeat([]byte{0x80}, maxVarintBytes)},
					{name: "overflowing ten byte prefix", wire: append(bytes.Repeat([]byte{0xff}, 9), 0x02)},
					{name: "canonical ten byte size exceeds bound", wire: tenByteCanonical},
					{name: "size exceeds bound without payload", wire: oversized},
					{name: "truncated payload", wire: []byte{0x02, 0x08}},
					{name: "invalid protobuf payload", wire: []byte{0x01, 0xff}},
				}
				for _, test := range cases {
					t.Run(test.name, func(t *testing.T) {
						var message ClientEnvelope
						err := NewReader(bytes.NewReader(test.wire)).Read(&message)
						if ports.RuntimeCodeOf(err) != ports.ProtocolViolation {
							t.Fatalf("Read() code = %v, want %v; error = %v", ports.RuntimeCodeOf(err), ports.ProtocolViolation, err)
						}
					})
				}
			},
		},
		{
			name: "clean eof is distinct from a truncated frame",
			run: func(t *testing.T) {
				var message ClientEnvelope
				if err := NewReader(bytes.NewReader(nil)).Read(&message); !errors.Is(err, io.EOF) {
					t.Fatalf("Read() error = %v, want EOF", err)
				}
			},
		},
		{
			name: "writer rejects an empty protobuf message",
			run: func(t *testing.T) {
				err := Write(io.Discard, &ClientEnvelope{})
				if ports.RuntimeCodeOf(err) != ports.ProtocolViolation {
					t.Fatalf("Write() code = %v, want %v; error = %v", ports.RuntimeCodeOf(err), ports.ProtocolViolation, err)
				}
			},
		},
		{
			name: "writer loops over short writes",
			run: func(t *testing.T) {
				message := &ClientEnvelope{RequestId: 9, Body: &ClientEnvelope_Ping{Ping: &Ping{Nonce: []byte("ping")}}}
				var wire bytes.Buffer
				if err := Write(shortWriter{writer: &wire, max: 1}, message); err != nil {
					t.Fatalf("Write() error = %v", err)
				}
				var decoded ClientEnvelope
				if err := NewReader(&wire).Read(&decoded); err != nil {
					t.Fatalf("Read() error = %v", err)
				}
				if !proto.Equal(&decoded, message) {
					t.Fatalf("decoded = %v, want %v", &decoded, message)
				}
			},
		},
		{
			name: "exact frame limit is accepted and plus one is rejected",
			run: func(t *testing.T) {
				messages := []struct {
					name     string
					size     int
					wantCode ports.RuntimeErrorCode
				}{
					{name: "exact", size: MaxFrameBytes},
					{name: "plus one", size: MaxFrameBytes + 1, wantCode: ports.RuntimeOverflow},
				}
				for _, test := range messages {
					t.Run(test.name, func(t *testing.T) {
						message := messageWithWireSize(t, test.size)
						var wire bytes.Buffer
						err := Write(&wire, message)
						if got := ports.RuntimeCodeOf(err); got != test.wantCode {
							t.Fatalf("Write() code = %v, want %v; error = %v", got, test.wantCode, err)
						}
						if err != nil {
							return
						}
						var decoded ClientEnvelope
						if err := NewReader(&wire).Read(&decoded); err != nil {
							t.Fatalf("Read() exact limit error = %v", err)
						}
					})
				}
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			test.run(t)
		})
	}
}

type shortWriter struct {
	writer io.Writer
	max    int
}

func (w shortWriter) Write(data []byte) (int, error) {
	if len(data) > w.max {
		data = data[:w.max]
	}
	return w.writer.Write(data)
}

func messageWithWireSize(t *testing.T, size int) *ClientEnvelope {
	t.Helper()
	message := &ClientEnvelope{}
	for dataSize := size; dataSize >= 0 && dataSize >= size-16; dataSize-- {
		unknown := protowire.AppendTag(nil, 99, protowire.BytesType)
		unknown = protowire.AppendBytes(unknown, make([]byte, dataSize))
		message.ProtoReflect().SetUnknown(unknown)
		if proto.Size(message) == size {
			return message
		}
	}
	t.Fatalf("could not construct protobuf message of size %d", size)
	return nil
}
