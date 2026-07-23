package domain

func applyCreateLeaf(snapshot *Snapshot, allocator *IDAllocator, command createLeafCommand) ([]pendingPTYIntent, error) {
	monitorIndex, screenIndex, ok := locateScreen(snapshot, command.screen)
	if !ok {
		return nil, reduceError(ReduceNotFound, func(err *ReduceError) { err.ID = command.screen })
	}
	screen := &snapshot.monitors[monitorIndex].screens[screenIndex]
	if screen.root != nil {
		return nil, reduceError(ReduceScreenNotEmpty, func(err *ReduceError) { err.ID = command.screen })
	}
	leafID, err := allocateID(allocator)
	if err != nil {
		return nil, err
	}
	ptyID, err := allocateID(allocator)
	if err != nil {
		return nil, err
	}
	screen.root = NewShellNode(leafID, ptyID)
	screen.focus = leafID
	return []pendingPTYIntent{{kind: pendingSpawn, leaf: leafID, pty: ptyID}}, nil
}

func applySplitLeaf(snapshot *Snapshot, allocator *IDAllocator, command splitLeafCommand) ([]pendingPTYIntent, error) {
	location, ok := locateNode(snapshot, command.target)
	if !ok {
		return nil, reduceError(ReduceNotFound, func(err *ReduceError) { err.ID = command.target })
	}
	if location.node.shell == nil {
		return nil, reduceError(ReduceNotLeaf, func(err *ReduceError) { err.ID = command.target })
	}
	splitID, err := allocateID(allocator)
	if err != nil {
		return nil, err
	}
	leafID, err := allocateID(allocator)
	if err != nil {
		return nil, err
	}
	ptyID, err := allocateID(allocator)
	if err != nil {
		return nil, err
	}

	axis := AxisHorizontal
	newFirst := command.placement == PlacementLeft || command.placement == PlacementAbove
	if command.placement == PlacementAbove || command.placement == PlacementBelow {
		axis = AxisVertical
	}
	leaf := NewShellNode(leafID, ptyID)
	first, second := location.node, leaf
	if newFirst {
		first, second = leaf, location.node
	}
	replacement := NewSplitNode(splitID, axis, 5000, first, second)
	screen := &snapshot.monitors[location.monitor].screens[location.screen]
	replaceAtPath(screen, location.path, replacement)
	normalizeChangedPath(screen.root, location.path, axis)
	screen.focus = leafID
	return []pendingPTYIntent{{kind: pendingSpawn, leaf: leafID, pty: ptyID}}, nil
}

func applyResizeSplit(snapshot *Snapshot, command resizeSplitCommand) error {
	location, ok := locateNode(snapshot, command.split)
	if !ok || location.node.split == nil {
		return reduceError(ReduceNotFound, func(err *ReduceError) { err.ID = command.split })
	}
	location.node.split.ratio = command.ratio
	return nil
}

func applySetFocusedLeaf(snapshot *Snapshot, command setFocusedLeafCommand) error {
	monitorIndex, screenIndex, ok := locateScreen(snapshot, command.screen)
	if !ok {
		return reduceError(ReduceNotFound, func(err *ReduceError) { err.ID = command.screen })
	}
	screen := &snapshot.monitors[monitorIndex].screens[screenIndex]
	if !nodeContains(screen.root, command.leaf) {
		return reduceError(ReduceNotFound, func(err *ReduceError) { err.ID = command.leaf; err.RelatedID = command.screen })
	}
	stack := []*LayoutNode{screen.root}
	for len(stack) > 0 {
		last := len(stack) - 1
		node := stack[last]
		stack = stack[:last]
		if node == nil {
			continue
		}
		if node.id == command.leaf {
			if node.shell == nil {
				return reduceError(ReduceNotLeaf, func(err *ReduceError) { err.ID = command.leaf; err.RelatedID = command.screen })
			}
			screen.focus = command.leaf
			return nil
		}
		if node.split != nil {
			stack = append(stack, node.split.second, node.split.first)
		}
	}
	return reduceError(ReduceNotFound, func(err *ReduceError) { err.ID = command.leaf; err.RelatedID = command.screen })
}
