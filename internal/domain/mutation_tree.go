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

func applyCloseLeaf(snapshot *Snapshot, command closeLeafCommand) ([]pendingPTYIntent, error) {
	location, ok := locateNode(snapshot, command.leaf)
	if !ok {
		return nil, reduceError(ReduceNotFound, func(err *ReduceError) { err.ID = command.leaf })
	}
	if location.node.shell == nil {
		return nil, reduceError(ReduceNotLeaf, func(err *ReduceError) { err.ID = command.leaf })
	}
	screen := &snapshot.monitors[location.monitor].screens[location.screen]
	leafID, ptyID := location.node.id, location.node.shell.pty
	oldFocus := screen.focus
	neighbor := structuralNeighborForLocation(location)
	detached := detachAtPath(screen, location)
	if oldFocus == leafID {
		screen.focus = neighbor
		if !nodeContains(screen.root, screen.focus) {
			screen.focus = firstLeafID(screen.root)
		}
	}
	if screen.root == nil {
		screen.focus = 0
	}
	normalizeAffectedAfterDetach(screen.root, detached)
	return []pendingPTYIntent{{kind: pendingTerminate, leaf: leafID, pty: ptyID}}, nil
}

type resolvedMoveDestination struct {
	monitor, screen int
	target          ObjectID
	placement       Placement
	empty           bool
}

func resolveMoveDestination(snapshot *Snapshot, source *LayoutNode, destination MoveDestination) (resolvedMoveDestination, error) {
	switch destination := destination.(type) {
	case relativeDestination:
		location, ok := locateNode(snapshot, destination.target)
		if !ok {
			return resolvedMoveDestination{}, reduceError(ReduceNotFound, func(err *ReduceError) { err.ID = destination.target })
		}
		if source.id == destination.target || nodeContains(source, destination.target) {
			return resolvedMoveDestination{}, reduceError(ReduceInvalidMove, func(err *ReduceError) { err.ID = source.id; err.RelatedID = destination.target })
		}
		if location.node.shell == nil {
			return resolvedMoveDestination{}, reduceError(ReduceNotLeaf, func(err *ReduceError) { err.ID = destination.target })
		}
		return resolvedMoveDestination{monitor: location.monitor, screen: location.screen, target: destination.target, placement: destination.placement}, nil
	case emptyScreenDestination:
		monitor, screen, ok := locateScreen(snapshot, destination.screen)
		if !ok {
			return resolvedMoveDestination{}, reduceError(ReduceNotFound, func(err *ReduceError) { err.ID = destination.screen })
		}
		if snapshot.monitors[monitor].screens[screen].root != nil {
			return resolvedMoveDestination{}, reduceError(ReduceScreenNotEmpty, func(err *ReduceError) { err.ID = destination.screen })
		}
		return resolvedMoveDestination{monitor: monitor, screen: screen, empty: true}, nil
	default:
		return resolvedMoveDestination{}, reduceError(ReduceInvalidCommand)
	}
}

func applyMoveSubtree(snapshot *Snapshot, allocator *IDAllocator, command moveSubtreeCommand) ([]pendingPTYIntent, error) {
	source, ok := locateNode(snapshot, command.source)
	if !ok {
		return nil, reduceError(ReduceNotFound, func(err *ReduceError) { err.ID = command.source })
	}
	destination, err := resolveMoveDestination(snapshot, source.node, command.destination)
	if err != nil {
		return nil, err
	}

	sourceScreen := &snapshot.monitors[source.monitor].screens[source.screen]
	oldSourceFocus := sourceScreen.focus
	focusWasMoved := nodeContains(source.node, oldSourceFocus)
	movedFocus := firstLeafID(source.node)
	if focusWasMoved {
		movedFocus = oldSourceFocus
	}
	neighbor := structuralNeighborForLocation(source)
	detached := detachAtPath(sourceScreen, source)
	if focusWasMoved {
		sourceScreen.focus = neighbor
		if !nodeContains(sourceScreen.root, sourceScreen.focus) {
			sourceScreen.focus = firstLeafID(sourceScreen.root)
		}
	}
	if sourceScreen.root == nil {
		sourceScreen.focus = 0
	}
	normalizeAffectedAfterDetach(sourceScreen.root, detached)

	sameScreen := source.monitor == destination.monitor && source.screen == destination.screen
	destinationScreen, err := graftMoveDestination(snapshot, allocator, destination, detached.node)
	if err != nil {
		return nil, err
	}
	repairMoveFocus(destinationScreen, sameScreen, oldSourceFocus, movedFocus)
	return nil, nil
}

func graftMoveDestination(snapshot *Snapshot, allocator *IDAllocator, destination resolvedMoveDestination, moved *LayoutNode) (*Screen, error) {
	screen := &snapshot.monitors[destination.monitor].screens[destination.screen]
	if destination.empty {
		screen.root = moved
		return screen, nil
	}

	target, ok := locateNode(snapshot, destination.target)
	if !ok || target.monitor != destination.monitor || target.screen != destination.screen || target.node.shell == nil {
		return nil, reduceError(ReduceNotLeaf, func(err *ReduceError) { err.ID = destination.target })
	}
	splitID, err := allocateID(allocator)
	if err != nil {
		return nil, err
	}
	axis := AxisHorizontal
	newFirst := destination.placement == PlacementLeft || destination.placement == PlacementAbove
	if destination.placement == PlacementAbove || destination.placement == PlacementBelow {
		axis = AxisVertical
	}
	first, second := target.node, moved
	if newFirst {
		first, second = moved, target.node
	}
	replacement := NewSplitNode(splitID, axis, 5000, first, second)
	replaceAtPath(screen, target.path, replacement)
	normalizeChangedPath(screen.root, target.path, axis)
	return screen, nil
}

func repairMoveFocus(destination *Screen, sameScreen bool, oldSourceFocus, movedFocus ObjectID) {
	if sameScreen {
		destination.focus = oldSourceFocus
		return
	}
	destination.focus = movedFocus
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
