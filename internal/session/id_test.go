package session

import (
	"math"
	"testing"
)

func TestObjectIDValid(t *testing.T) {
	tests := []struct {
		name string
		id   ObjectID
		want bool
	}{
		{name: "zero", id: 0, want: false},
		{name: "one", id: 1, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.id.Valid(); got != tt.want {
				t.Fatalf("Valid()=%v, want %v", got, tt.want)
			}
		})
	}
}

func TestIDAllocatorSequentialAndRestorable(t *testing.T) {
	tests := []struct {
		name string
		make func(uint64) IDAllocator
	}{
		{name: "new", make: NewIDAllocator},
		{name: "restored", make: RestoreIDAllocator},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := tt.make(41)
			id, err := a.Allocate()
			if err != nil || id != 41 {
				t.Fatalf("got %d, %v", id, err)
			}
			b := RestoreIDAllocator(a.Next())
			id, err = b.Allocate()
			if err != nil || id != 42 {
				t.Fatalf("got %d, %v", id, err)
			}
		})
	}
}

func TestIDAllocatorExhaustion(t *testing.T) {
	tests := []struct {
		name string
		make func() IDAllocator
	}{
		{name: "new zero", make: func() IDAllocator { return NewIDAllocator(0) }},
		{name: "restored zero", make: func() IDAllocator { return RestoreIDAllocator(0) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := tt.make()
			for range 2 {
				if _, err := a.Allocate(); err != ErrIDExhausted {
					t.Fatalf("got %v, want ErrIDExhausted", err)
				}
				if a.Next() != 0 {
					t.Fatalf("next=%d", a.Next())
				}
			}
		})
	}

	a := NewIDAllocator(math.MaxUint64)
	id, err := a.Allocate()
	if err != nil || id != math.MaxUint64 {
		t.Fatalf("got %d, %v", id, err)
	}
	for range 2 {
		if _, err := a.Allocate(); err != ErrIDExhausted {
			t.Fatalf("got %v, want ErrIDExhausted", err)
		}
		if a.Next() != 0 {
			t.Fatalf("next=%d", a.Next())
		}
	}
}
