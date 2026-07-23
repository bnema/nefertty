package domain

type PTYIntent interface{ isPTYIntent() }

type IntentID struct {
	Revision uint64
	Ordinal  uint32
}

type SpawnPTY struct {
	ID            IntentID
	LeafID, PTYID ObjectID
}
type TerminatePTY struct {
	ID            IntentID
	LeafID, PTYID ObjectID
}

func (SpawnPTY) isPTYIntent()     {}
func (TerminatePTY) isPTYIntent() {}

type pendingIntentKind uint8

const (
	pendingSpawn pendingIntentKind = iota + 1
	pendingTerminate
)

type pendingPTYIntent struct {
	kind      pendingIntentKind
	leaf, pty ObjectID
}

func finalizeIntents(pending []pendingPTYIntent, revision uint64) []PTYIntent {
	if len(pending) == 0 {
		return nil
	}
	intents := make([]PTYIntent, len(pending))
	for index, intent := range pending {
		id := IntentID{Revision: revision, Ordinal: uint32(index)}
		if intent.kind == pendingSpawn {
			intents[index] = SpawnPTY{ID: id, LeafID: intent.leaf, PTYID: intent.pty}
		} else {
			intents[index] = TerminatePTY{ID: id, LeafID: intent.leaf, PTYID: intent.pty}
		}
	}
	return intents
}
