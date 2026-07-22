package session

import "errors"

type ObjectID uint64

func (id ObjectID) Valid() bool { return id != 0 }

var ErrIDExhausted = errors.New("object ID allocator exhausted")

type IDAllocator struct{ next uint64 }

func NewIDAllocator(next uint64) IDAllocator     { return IDAllocator{next: next} }
func RestoreIDAllocator(next uint64) IDAllocator { return IDAllocator{next: next} }
func (a *IDAllocator) Next() uint64              { return a.next }
func (a *IDAllocator) Allocate() (ObjectID, error) {
	if a.next == 0 {
		return 0, ErrIDExhausted
	}
	id := ObjectID(a.next)
	a.next++
	return id, nil
}
