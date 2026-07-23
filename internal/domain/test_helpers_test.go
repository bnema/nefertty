package domain

import (
	"errors"
	"reflect"
	"testing"
)

func mustSnapshot(t *testing.T, revision uint64, monitors []Monitor) *Snapshot {
	t.Helper()
	snapshot, err := NewSnapshot(revision, monitors)
	if err != nil {
		t.Fatalf("NewSnapshot(): %v", err)
	}
	return snapshot
}

func mustRatio(t *testing.T, value uint16) SplitRatio {
	t.Helper()
	ratio, err := NewSplitRatio(value)
	if err != nil {
		t.Fatalf("NewSplitRatio(): %v", err)
	}
	return ratio
}

func snapshotDigest(snapshot *Snapshot) *Snapshot {
	if snapshot == nil {
		return nil
	}
	return cloneSnapshot(snapshot)
}

func requireReduceCode(t *testing.T, err error, code ReduceErrorCode) {
	t.Helper()
	var reduceErr *ReduceError
	if !errors.As(err, &reduceErr) || reduceErr.Code != code {
		t.Fatalf("error = %#v, want ReduceError code %q", err, code)
	}
}

func requireCanonicalReduction(t *testing.T, reduction Reduction) {
	t.Helper()
	if reduction.Snapshot == nil || len(Validate(reduction.Snapshot)) != 0 {
		t.Fatalf("reduction is not canonical: %#v", Validate(reduction.Snapshot))
	}
}

func requireInputsUnchanged(t *testing.T, snapshot *Snapshot, before *Snapshot, allocator IDAllocator, next uint64) {
	t.Helper()
	if !reflect.DeepEqual(snapshot, before) {
		t.Fatalf("snapshot input changed")
	}
	if allocator.Next() != next {
		t.Fatalf("allocator next = %d, want %d", allocator.Next(), next)
	}
}
