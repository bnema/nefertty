package ports

import "errors"

// ErrorCode identifies a stable persistence failure category.
type ErrorCode string

const (
	RuntimeDirUnavailable  ErrorCode = "runtime_dir_unavailable"
	UnsafePath             ErrorCode = "unsafe_path"
	OpenTimeout            ErrorCode = "open_timeout"
	OpenFailed             ErrorCode = "open_failed"
	UnknownVersion         ErrorCode = "unknown_version"
	CorruptStore           ErrorCode = "corrupt_store"
	LimitExceeded          ErrorCode = "limit_exceeded"
	PersistedConflict      ErrorCode = "persisted_conflict"
	IntentCollision        ErrorCode = "intent_collision"
	InvalidIntentID        ErrorCode = "invalid_intent_id"
	AckNotHead             ErrorCode = "ack_not_head"
	StorageIO              ErrorCode = "storage_io"
	StorageCommitUncertain ErrorCode = "storage_commit_uncertain"
	RecoveryRequired       ErrorCode = "recovery_required"
	Closed                 ErrorCode = "closed"
)

// PersistenceError exposes a stable code while keeping its cause out of the
// user-visible error message.
type PersistenceError struct {
	Code  ErrorCode
	cause error
}

func (e *PersistenceError) Error() string { return string(e.Code) }

func (e *PersistenceError) Unwrap() error { return e.cause }

// NewError wraps cause with a stable persistence error code.
func NewError(code ErrorCode, cause error) error {
	return &PersistenceError{Code: code, cause: cause}
}

// CodeOf returns the persistence code in err's chain, or the empty code when
// err does not contain a PersistenceError.
func CodeOf(err error) ErrorCode {
	var target *PersistenceError
	if errors.As(err, &target) {
		return target.Code
	}
	return ""
}
