package ports

import (
	"errors"
	"fmt"
	"testing"
)

func TestRuntimeError(t *testing.T) {
	cause := errors.New("cause")
	tests := []struct {
		name string
		err  error
		want RuntimeErrorCode
	}{
		{name: "pty unavailable", err: NewRuntimeError(PTYUnavailable, cause), want: PTYUnavailable},
		{name: "pty not found", err: NewRuntimeError(PTYNotFound, cause), want: PTYNotFound},
		{name: "runtime invariant", err: NewRuntimeError(RuntimeInvariant, cause), want: RuntimeInvariant},
		{name: "runtime overflow wrapped", err: fmt.Errorf("operation: %w", NewRuntimeError(RuntimeOverflow, cause)), want: RuntimeOverflow},
		{name: "runtime recovery required", err: NewRuntimeError(RuntimeRecoveryRequired, cause), want: RuntimeRecoveryRequired},
		{name: "protocol violation", err: NewRuntimeError(ProtocolViolation, cause), want: ProtocolViolation},
		{name: "client busy", err: NewRuntimeError(ClientBusy, cause), want: ClientBusy},
		{name: "ordinary", err: cause, want: 0},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := RuntimeCodeOf(test.err); got != test.want {
				t.Fatalf("RuntimeCodeOf() = %q, want %q", got, test.want)
			}
		})
	}
}

func TestRuntimeErrorCodes(t *testing.T) {
	tests := []struct {
		name   string
		code   RuntimeErrorCode
		number uint8
		wire   string
	}{
		{name: "pty unavailable", code: PTYUnavailable, number: 1, wire: "pty_unavailable"},
		{name: "pty not found", code: PTYNotFound, number: 2, wire: "pty_not_found"},
		{name: "runtime invariant", code: RuntimeInvariant, number: 3, wire: "runtime_invariant"},
		{name: "runtime overflow", code: RuntimeOverflow, number: 4, wire: "runtime_overflow"},
		{name: "runtime recovery required", code: RuntimeRecoveryRequired, number: 5, wire: "runtime_recovery_required"},
		{name: "protocol violation", code: ProtocolViolation, number: 6, wire: "protocol_violation"},
		{name: "client busy", code: ClientBusy, number: 7, wire: "client_busy"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := uint8(test.code); got != test.number {
				t.Fatalf("RuntimeErrorCode = %d, want %d", got, test.number)
			}
			if got := test.code.String(); got != test.wire {
				t.Fatalf("RuntimeErrorCode.String() = %q, want %q", got, test.wire)
			}
		})
	}
}

func TestRuntimeErrorWrapping(t *testing.T) {
	cause := errors.New("cause")
	tests := []struct {
		name string
		err  error
	}{
		{name: "new runtime error", err: NewRuntimeError(RuntimeInvariant, cause)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if !errors.Is(test.err, cause) {
				t.Fatal("runtime error does not preserve cause")
			}
		})
	}
}
