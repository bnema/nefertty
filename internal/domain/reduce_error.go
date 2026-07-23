package domain

import "fmt"

type ReduceErrorCode string

const (
	ReduceInvalidSnapshot       ReduceErrorCode = "invalid_snapshot"
	ReduceStaleRevision         ReduceErrorCode = "stale_revision"
	ReduceAllocatorInconsistent ReduceErrorCode = "allocator_inconsistent"
	ReduceAllocationExhausted   ReduceErrorCode = "allocation_exhausted"
	ReduceRevisionExhausted     ReduceErrorCode = "revision_exhausted"
	ReduceInvalidCommand        ReduceErrorCode = "invalid_command"
	ReduceNotFound              ReduceErrorCode = "not_found"
	ReduceNotLeaf               ReduceErrorCode = "not_leaf"
	ReduceScreenNotEmpty        ReduceErrorCode = "screen_not_empty"
	ReduceMonitorNotEmpty       ReduceErrorCode = "monitor_not_empty"
	ReduceLastScreen            ReduceErrorCode = "last_screen"
	ReduceInvalidMove           ReduceErrorCode = "invalid_move"
	ReduceValidationFailed      ReduceErrorCode = "validation_failed"
)

type ReduceError struct {
	Code             ReduceErrorCode
	ID               ObjectID
	RelatedID        ObjectID
	ExpectedRevision uint64
	CurrentRevision  uint64
	Validation       []ValidationError
}

func (e *ReduceError) Error() string {
	return fmt.Sprintf("%s(id=%d,related=%d,expected=%d,current=%d,validation=%v)", e.Code, e.ID, e.RelatedID, e.ExpectedRevision, e.CurrentRevision, e.Validation)
}

func reduceError(code ReduceErrorCode, options ...func(*ReduceError)) *ReduceError {
	err := &ReduceError{Code: code}
	for _, option := range options {
		option(err)
	}
	err.Validation = append([]ValidationError(nil), err.Validation...)
	return err
}
