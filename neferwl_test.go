package nefertty_test

import (
	"testing"

	"github.com/bnema/neferwl/wire"
)

func TestNeferWLHeaderSize(t *testing.T) {
	tests := []struct {
		name string
		got  int
		want int
	}{
		{name: "wire header", got: wire.HeaderSize, want: 8},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.got != tc.want {
				t.Fatalf("HeaderSize = %d, want %d", tc.got, tc.want)
			}
		})
	}
}
