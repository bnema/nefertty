package sessionproto

import (
	"bufio"
	"bytes"
	"errors"
	"io"

	"github.com/bnema/nefertty/internal/ports"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

var (
	errEmptyFrame       = errors.New("empty protobuf frame")
	errInvalidMessage   = errors.New("invalid protobuf message")
	errNonCanonicalSize = errors.New("non-canonical protobuf frame size")
	errVarintOverflow   = errors.New("protobuf frame size varint overflow")
	errFrameTooLarge    = errors.New("protobuf frame exceeds size limit")
)

// Reader reads canonical length-delimited protobuf messages from a stream.
// It validates the length before allocating payload storage.
type Reader struct {
	r *bufio.Reader
}

func NewReader(r io.Reader) *Reader {
	return &Reader{r: bufio.NewReader(r)}
}

func (r *Reader) Read(message proto.Message) error {
	if r == nil || r.r == nil || message == nil || !message.ProtoReflect().IsValid() {
		return protocolError(errInvalidMessage)
	}

	size, err := r.readSize()
	if err != nil {
		return err
	}
	payload := make([]byte, int(size))
	if _, err := io.ReadFull(r.r, payload); err != nil {
		return protocolError(err)
	}
	if err := (proto.UnmarshalOptions{DiscardUnknown: false}).Unmarshal(payload, message); err != nil {
		return protocolError(err)
	}
	return nil
}

func (r *Reader) readSize() (uint64, error) {
	var prefix [maxVarintBytes]byte
	for index := range prefix {
		value, err := r.r.ReadByte()
		if err != nil {
			if index == 0 && errors.Is(err, io.EOF) {
				return 0, io.EOF
			}
			if errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			return 0, protocolError(err)
		}
		prefix[index] = value
		if value&0x80 != 0 {
			if index == len(prefix)-1 {
				return 0, protocolError(errVarintOverflow)
			}
			continue
		}

		encoded := prefix[:index+1]
		size, consumed := protowire.ConsumeVarint(encoded)
		if consumed < 0 {
			return 0, protocolError(errVarintOverflow)
		}
		if !bytes.Equal(encoded, protowire.AppendVarint(nil, size)) {
			return 0, protocolError(errNonCanonicalSize)
		}
		if size == 0 {
			return 0, protocolError(errEmptyFrame)
		}
		if size > MaxFrameBytes {
			return 0, protocolError(errFrameTooLarge)
		}
		return size, nil
	}
	return 0, protocolError(errVarintOverflow)
}

// Write writes one canonical length-delimited protobuf message. It handles
// writers that accept only part of a buffer per call.
func Write(w io.Writer, message proto.Message) error {
	if w == nil || message == nil || !message.ProtoReflect().IsValid() {
		return protocolError(errInvalidMessage)
	}
	payload, err := (proto.MarshalOptions{Deterministic: true}).Marshal(message)
	if err != nil {
		return protocolError(err)
	}
	if len(payload) == 0 {
		return protocolError(errEmptyFrame)
	}
	if len(payload) > MaxFrameBytes {
		return ports.NewRuntimeError(ports.RuntimeOverflow, errFrameTooLarge)
	}
	if err := writeAll(w, protowire.AppendVarint(nil, uint64(len(payload)))); err != nil {
		return err
	}
	return writeAll(w, payload)
}

func writeAll(w io.Writer, data []byte) error {
	for len(data) != 0 {
		written, err := w.Write(data)
		if written < 0 || written > len(data) {
			return io.ErrShortWrite
		}
		data = data[written:]
		if err != nil {
			return err
		}
		if written == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

func protocolError(cause error) error {
	return ports.NewRuntimeError(ports.ProtocolViolation, cause)
}
