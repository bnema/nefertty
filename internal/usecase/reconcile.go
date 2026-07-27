package usecase

import (
	"context"
	"fmt"
	"sort"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
)

const (
	defaultPTYRows uint32 = 24
	defaultPTYCols uint32 = 80
)

var defaultSize = func() ports.PTYSize {
	size, err := ports.NewPTYSize(defaultPTYRows, defaultPTYCols)
	if err != nil {
		panic(fmt.Sprintf("construct default PTY size: %v", err))
	}
	return size
}()

func defaultPTYSize() ports.PTYSize { return defaultSize }

type desiredPTY struct {
	LeafID domain.ObjectID
	PTYID  domain.ObjectID
}

func desiredPTYs(snapshot *domain.Snapshot) ([]desiredPTY, error) {
	if snapshot == nil {
		return nil, ports.NewRuntimeError(ports.RuntimeInvariant, fmt.Errorf("nil snapshot"))
	}
	leaves := snapshot.LeavesDepthFirst()
	desired := make([]desiredPTY, 0, len(leaves))
	seen := make(map[domain.ObjectID]domain.ObjectID, len(leaves))
	for _, leaf := range leaves {
		if leaf == nil || !leaf.ID().Valid() || !leaf.PTY().Valid() {
			return nil, ports.NewRuntimeError(ports.RuntimeInvariant, fmt.Errorf("invalid shell identity"))
		}
		if owner, exists := seen[leaf.PTY()]; exists {
			return nil, ports.NewRuntimeError(ports.RuntimeInvariant, fmt.Errorf("pty %d owned by leaves %d and %d", leaf.PTY(), owner, leaf.ID()))
		}
		seen[leaf.PTY()] = leaf.ID()
		desired = append(desired, desiredPTY{LeafID: leaf.ID(), PTYID: leaf.PTY()})
	}
	sort.Slice(desired, func(i, j int) bool { return desired[i].PTYID < desired[j].PTYID })
	return desired, nil
}

func (r *SessionRuntime) reconcile(ctx context.Context, desired []desiredPTY) error {
	failed, retryCode, err := r.reconcilePass(ctx, desired)
	r.pendingReconcile = failed
	r.reconcileRetry.errCode = retryCode
	if len(failed) == 0 {
		r.reconcileRetry.retryAfter = 0
	}
	return err
}

func (r *SessionRuntime) reconcilePass(ctx context.Context, desired []desiredPTY) ([]desiredPTY, ports.RuntimeErrorCode, error) {
	failed := make([]desiredPTY, 0)
	var retryCode ports.RuntimeErrorCode
	retryCodeSet := false
	for _, item := range desired {
		if leafID, exists := r.livePTY[item.PTYID]; exists {
			if leafID != item.LeafID {
				return nil, 0, ports.NewRuntimeError(ports.RuntimeInvariant, fmt.Errorf("live pty %d belongs to leaf %d, not %d", item.PTYID, leafID, item.LeafID))
			}
			continue
		}
		size := defaultPTYSize()
		if pending, exists := r.pendingSizes[item.PTYID]; exists {
			size = pending
		}
		status, err := r.pty.Ensure(ctx, item.LeafID, item.PTYID, size)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, 0, ctxErr
			}
			if ports.RuntimeCodeOf(err) == ports.ProtocolViolation {
				return nil, 0, ports.NewRuntimeError(ports.RuntimeInvariant, err)
			}
			if isFatalRuntimeError(err) {
				return nil, 0, fatalRuntimeError(err)
			}
			if !retryCodeSet {
				retryCode = ports.RuntimeCodeOf(err)
				retryCodeSet = true
			}
			failed = append(failed, item)
			continue
		}
		if status.LeafID != item.LeafID || status.PTYID != item.PTYID {
			return nil, 0, ports.NewRuntimeError(ports.RuntimeInvariant, fmt.Errorf("ensure returned leaf %d pty %d for leaf %d pty %d", status.LeafID, status.PTYID, item.LeafID, item.PTYID))
		}
		r.livePTY[item.PTYID] = item.LeafID
	}
	return failed, retryCode, nil
}

func (r *SessionRuntime) prunePendingReconcile(snapshot *domain.Snapshot) error {
	if len(r.pendingReconcile) == 0 {
		return nil
	}
	desired, err := desiredPTYs(snapshot)
	if err != nil {
		return err
	}
	canonical := make(map[domain.ObjectID]domain.ObjectID, len(desired))
	for _, item := range desired {
		canonical[item.PTYID] = item.LeafID
	}
	kept := r.pendingReconcile[:0]
	for _, item := range r.pendingReconcile {
		if canonical[item.PTYID] == item.LeafID {
			kept = append(kept, item)
		}
	}
	r.pendingReconcile = kept
	if len(kept) == 0 {
		r.resetRetry(&r.reconcileRetry)
	}
	return nil
}
