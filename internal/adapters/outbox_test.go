package adapters

import (
	"testing"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
)

func TestStoreFIFOAndAck(t *testing.T) {
	tests := []struct {
		name string
		run  func(*testing.T, ports.SessionStore)
	}{
		{"future ack refused", func(t *testing.T, store ports.SessionStore) {
			requireStoreCode(t, store.AckHead(domain.IntentID{Revision: 1, Ordinal: 1}), ports.AckNotHead)
		}},
		{"invalid ack refused", func(t *testing.T, store ports.SessionStore) {
			requireStoreCode(t, store.AckHead(domain.IntentID{}), ports.InvalidIntentID)
		}},
		{"head ack and duplicate are durable", func(t *testing.T, store ports.SessionStore) {
			id := domain.IntentID{Revision: 1}
			if err := store.AckHead(id); err != nil {
				t.Fatal(err)
			}
			if err := store.AckHead(id); err != nil {
				t.Fatal(err)
			}
			_, ok, err := store.Head()
			if err != nil || ok {
				t.Fatalf("head present=%v err=%v", ok, err)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := openTestStore(t)
			if err := store.Commit(testCommit(t)); err != nil {
				t.Fatal(err)
			}
			tt.run(t, store)
		})
	}
}
