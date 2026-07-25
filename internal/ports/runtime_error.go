package ports

import "errors"

// RuntimeErrorCode identifies a stable runtime failure category.
type RuntimeErrorCode uint8

const (
	PTYUnavailable          RuntimeErrorCode = 1
	PTYNotFound             RuntimeErrorCode = 2
	RuntimeInvariant        RuntimeErrorCode = 3
	RuntimeOverflow         RuntimeErrorCode = 4
	RuntimeRecoveryRequired RuntimeErrorCode = 5
	ProtocolViolation       RuntimeErrorCode = 6
	ClientBusy              RuntimeErrorCode = 7
)

// RuntimeError exposes a stable code while preserving the original cause only
// for local error inspection.
type RuntimeError struct {
	code  RuntimeErrorCode
	cause error
}

func (e *RuntimeError) Error() string { return e.code.String() }

func (e *RuntimeError) Unwrap() error { return e.cause }

func (c RuntimeErrorCode) String() string {
	switch c {
	case PTYUnavailable:
		return "pty_unavailable"
	case PTYNotFound:
		return "pty_not_found"
	case RuntimeInvariant:
		return "runtime_invariant"
	case RuntimeOverflow:
		return "runtime_overflow"
	case RuntimeRecoveryRequired:
		return "runtime_recovery_required"
	case ProtocolViolation:
		return "protocol_violation"
	case ClientBusy:
		return "client_busy"
	default:
		return "runtime_error"
	}
}

// NewRuntimeError wraps cause with code. The result preserves errors.Is and
// errors.As behavior for cause.
func NewRuntimeError(code RuntimeErrorCode, cause error) error {
	return &RuntimeError{code: code, cause: cause}
}

// RuntimeCodeOf returns the first runtime code in err's wrapping chain, or
// zero when err does not contain a RuntimeError.
func RuntimeCodeOf(err error) RuntimeErrorCode {
	var target *RuntimeError
	if errors.As(err, &target) {
		return target.code
	}
	return 0
}
