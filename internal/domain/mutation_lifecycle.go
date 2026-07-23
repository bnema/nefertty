package domain

func applyCommand(snapshot *Snapshot, allocator *IDAllocator, command Command) ([]pendingPTYIntent, error) {
	switch command := command.(type) {
	case createMonitorCommand:
		return nil, applyCreateMonitor(snapshot, allocator)
	case createScreenCommand:
		return nil, applyCreateScreen(snapshot, allocator, command)
	case activateScreenCommand:
		return nil, applyActivateScreen(snapshot, command)
	case removeScreenCommand:
		return nil, applyRemoveScreen(snapshot, command)
	case removeMonitorCommand:
		return nil, applyRemoveMonitor(snapshot, command)
	case setOutputBindingHintCommand:
		return nil, applySetOutputBindingHint(snapshot, command)
	case createLeafCommand:
		return applyCreateLeaf(snapshot, allocator, command)
	case splitLeafCommand:
		return applySplitLeaf(snapshot, allocator, command)
	case resizeSplitCommand:
		return nil, applyResizeSplit(snapshot, command)
	case setFocusedLeafCommand:
		return nil, applySetFocusedLeaf(snapshot, command)
	case closeLeafCommand:
		return applyCloseLeaf(snapshot, command)
	case moveSubtreeCommand:
		return applyMoveSubtree(snapshot, allocator, command)
	default:
		return nil, reduceError(ReduceInvalidCommand)
	}
}

func findMonitor(snapshot *Snapshot, id ObjectID) (int, bool) {
	for index := range snapshot.monitors {
		if snapshot.monitors[index].id == id {
			return index, true
		}
	}
	return 0, false
}

func findScreen(snapshot *Snapshot, id ObjectID) (int, int, bool) {
	for monitorIndex := range snapshot.monitors {
		for screenIndex := range snapshot.monitors[monitorIndex].screens {
			if snapshot.monitors[monitorIndex].screens[screenIndex].id == id {
				return monitorIndex, screenIndex, true
			}
		}
	}
	return 0, 0, false
}

func applyCreateMonitor(snapshot *Snapshot, allocator *IDAllocator) error {
	monitorID, err := allocateID(allocator)
	if err != nil {
		return err
	}
	screenID, err := allocateID(allocator)
	if err != nil {
		return err
	}
	snapshot.monitors = append(snapshot.monitors, Monitor{id: monitorID, screens: []Screen{{id: screenID}}, activeScreen: screenID})
	return nil
}

func applyCreateScreen(snapshot *Snapshot, allocator *IDAllocator, command createScreenCommand) error {
	monitorIndex, ok := findMonitor(snapshot, command.monitor)
	if !ok {
		return reduceError(ReduceNotFound, func(err *ReduceError) { err.ID = command.monitor })
	}
	screenID, err := allocateID(allocator)
	if err != nil {
		return err
	}
	monitor := &snapshot.monitors[monitorIndex]
	monitor.screens = append(monitor.screens, Screen{id: screenID})
	return nil
}

func applyActivateScreen(snapshot *Snapshot, command activateScreenCommand) error {
	monitorIndex, ok := findMonitor(snapshot, command.monitor)
	if !ok {
		return reduceError(ReduceNotFound, func(err *ReduceError) { err.ID = command.monitor })
	}
	monitor := &snapshot.monitors[monitorIndex]
	for screenIndex := range monitor.screens {
		if monitor.screens[screenIndex].id == command.screen {
			monitor.activeScreen = command.screen
			return nil
		}
	}
	return reduceError(ReduceNotFound, func(err *ReduceError) { err.ID = command.screen; err.RelatedID = command.monitor })
}

func applyRemoveScreen(snapshot *Snapshot, command removeScreenCommand) error {
	monitorIndex, screenIndex, ok := findScreen(snapshot, command.screen)
	if !ok {
		return reduceError(ReduceNotFound, func(err *ReduceError) { err.ID = command.screen })
	}
	monitor := &snapshot.monitors[monitorIndex]
	if monitor.screens[screenIndex].root != nil {
		return reduceError(ReduceScreenNotEmpty, func(err *ReduceError) { err.ID = command.screen })
	}
	if len(monitor.screens) == 1 {
		return reduceError(ReduceLastScreen, func(err *ReduceError) { err.ID = command.screen; err.RelatedID = monitor.id })
	}
	wasActive := monitor.activeScreen == command.screen
	monitor.screens = append(monitor.screens[:screenIndex], monitor.screens[screenIndex+1:]...)
	if wasActive {
		monitor.activeScreen = monitor.screens[0].id
	}
	return nil
}

func applyRemoveMonitor(snapshot *Snapshot, command removeMonitorCommand) error {
	monitorIndex, ok := findMonitor(snapshot, command.monitor)
	if !ok {
		return reduceError(ReduceNotFound, func(err *ReduceError) { err.ID = command.monitor })
	}
	for screenIndex := range snapshot.monitors[monitorIndex].screens {
		if snapshot.monitors[monitorIndex].screens[screenIndex].root != nil {
			return reduceError(ReduceMonitorNotEmpty, func(err *ReduceError) { err.ID = command.monitor })
		}
	}
	snapshot.monitors = append(snapshot.monitors[:monitorIndex], snapshot.monitors[monitorIndex+1:]...)
	return nil
}

func applySetOutputBindingHint(snapshot *Snapshot, command setOutputBindingHintCommand) error {
	monitorIndex, ok := findMonitor(snapshot, command.monitor)
	if !ok {
		return reduceError(ReduceNotFound, func(err *ReduceError) { err.ID = command.monitor })
	}
	snapshot.monitors[monitorIndex].outputBindingHint = copyOutputBindingHint(command.hint)
	return nil
}
