package deps_test

import (
	"testing"

	"github.com/bnema/neferwl/wire"
)

func TestNeferWLHeaderSize(t *testing.T) {
	if wire.HeaderSize != 8 {
		t.Fatalf("wire.HeaderSize = %d, want 8", wire.HeaderSize)
	}
}
