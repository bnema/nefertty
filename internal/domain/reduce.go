package domain

import "math"

type Reduction struct {
	Snapshot  *Snapshot
	Allocator IDAllocator
	Intents   []PTYIntent
}

func Reduce(snapshot *Snapshot, allocator IDAllocator, request VersionedCommand) (Reduction, error) {
	if snapshot == nil {
		return Reduction{}, reduceError(ReduceInvalidSnapshot)
	}
	if request.ExpectedRevision != snapshot.revision {
		return Reduction{}, reduceError(ReduceStaleRevision, func(err *ReduceError) {
			err.ExpectedRevision = request.ExpectedRevision
			err.CurrentRevision = snapshot.revision
		})
	}
	if errs := Validate(snapshot); len(errs) != 0 {
		return Reduction{}, reduceError(ReduceInvalidSnapshot, func(err *ReduceError) { err.Validation = errs })
	}
	if !allocatorConsistent(snapshot, allocator) {
		return Reduction{}, reduceError(ReduceAllocatorInconsistent)
	}
	if request.Command == nil {
		return Reduction{}, reduceError(ReduceInvalidCommand)
	}

	candidate := cloneSnapshot(snapshot)
	candidateAllocator := RestoreIDAllocator(allocator.Next())
	pending, err := applyCandidateCommand(candidate, &candidateAllocator, request.Command)
	if err != nil {
		return Reduction{}, err
	}
	if errs := Validate(candidate); len(errs) != 0 {
		return Reduction{}, reduceError(ReduceValidationFailed, func(err *ReduceError) { err.Validation = errs })
	}
	if candidate.revision == math.MaxUint64 {
		return Reduction{}, reduceError(ReduceRevisionExhausted, func(err *ReduceError) { err.CurrentRevision = candidate.revision })
	}
	candidate.revision++
	return Reduction{Snapshot: candidate, Allocator: candidateAllocator, Intents: finalizeIntents(pending, candidate.revision)}, nil
}

func applyCandidateCommand(snapshot *Snapshot, allocator *IDAllocator, command Command) ([]pendingPTYIntent, error) {
	switch command := command.(type) {
	case closeLeafCommand:
		return applyCloseLeaf(snapshot, command)
	case moveSubtreeCommand:
		return applyMoveSubtree(snapshot, allocator, command)
	default:
		return applyCommand(snapshot, allocator, command)
	}
}

func allocatorConsistent(snapshot *Snapshot, allocator IDAllocator) bool {
	if allocator.Next() == 0 {
		return true
	}
	var maximum ObjectID
	observe := func(id ObjectID) {
		if id > maximum {
			maximum = id
		}
	}
	for monitorIndex := range snapshot.monitors {
		monitor := &snapshot.monitors[monitorIndex]
		observe(monitor.id)
		for screenIndex := range monitor.screens {
			screen := &monitor.screens[screenIndex]
			observe(screen.id)
			stack := []*LayoutNode{screen.root}
			for len(stack) != 0 {
				last := len(stack) - 1
				node := stack[last]
				stack = stack[:last]
				if node == nil {
					continue
				}
				observe(node.id)
				if node.shell != nil {
					observe(node.shell.pty)
				}
				if node.split != nil {
					stack = append(stack, node.split.second, node.split.first)
				}
			}
		}
	}
	return ObjectID(allocator.Next()) > maximum
}

func allocateID(allocator *IDAllocator) (ObjectID, error) {
	id, err := allocator.Allocate()
	if err != nil {
		return 0, reduceError(ReduceAllocationExhausted)
	}
	return id, nil
}
