package domain

import "errors"

type Command interface{ isCommand() }

type VersionedCommand struct {
	ExpectedRevision uint64
	Command          Command
}

type Placement uint8

const (
	PlacementLeft Placement = iota + 1
	PlacementRight
	PlacementAbove
	PlacementBelow
)

type MoveDestination interface{ isMoveDestination() }

var ErrInvalidCommandPayload = errors.New("invalid command payload")

type createMonitorCommand struct{}
type createScreenCommand struct{ monitor ObjectID }
type activateScreenCommand struct{ monitor, screen ObjectID }
type removeScreenCommand struct{ screen ObjectID }
type removeMonitorCommand struct{ monitor ObjectID }
type setOutputBindingHintCommand struct {
	monitor ObjectID
	hint    *OutputBindingHint
}
type createLeafCommand struct{ screen ObjectID }
type splitLeafCommand struct {
	target    ObjectID
	placement Placement
}
type resizeSplitCommand struct {
	split ObjectID
	ratio SplitRatio
}
type setFocusedLeafCommand struct{ screen, leaf ObjectID }
type closeLeafCommand struct{ leaf ObjectID }
type relativeDestination struct {
	target    ObjectID
	placement Placement
}
type emptyScreenDestination struct{ screen ObjectID }
type moveSubtreeCommand struct {
	source      ObjectID
	destination MoveDestination
}

func (createMonitorCommand) isCommand()           {}
func (createScreenCommand) isCommand()            {}
func (activateScreenCommand) isCommand()          {}
func (removeScreenCommand) isCommand()            {}
func (removeMonitorCommand) isCommand()           {}
func (setOutputBindingHintCommand) isCommand()    {}
func (createLeafCommand) isCommand()              {}
func (splitLeafCommand) isCommand()               {}
func (resizeSplitCommand) isCommand()             {}
func (setFocusedLeafCommand) isCommand()          {}
func (closeLeafCommand) isCommand()               {}
func (moveSubtreeCommand) isCommand()             {}
func (relativeDestination) isMoveDestination()    {}
func (emptyScreenDestination) isMoveDestination() {}

func NewCreateMonitor() Command { return createMonitorCommand{} }
func NewCreateScreen(monitor ObjectID) (Command, error) {
	if !monitor.Valid() {
		return nil, ErrInvalidCommandPayload
	}
	return createScreenCommand{monitor: monitor}, nil
}
func NewActivateScreen(monitor, screen ObjectID) (Command, error) {
	if !monitor.Valid() || !screen.Valid() {
		return nil, ErrInvalidCommandPayload
	}
	return activateScreenCommand{monitor: monitor, screen: screen}, nil
}
func NewRemoveScreen(screen ObjectID) (Command, error) {
	if !screen.Valid() {
		return nil, ErrInvalidCommandPayload
	}
	return removeScreenCommand{screen: screen}, nil
}
func NewRemoveMonitor(monitor ObjectID) (Command, error) {
	if !monitor.Valid() {
		return nil, ErrInvalidCommandPayload
	}
	return removeMonitorCommand{monitor: monitor}, nil
}
func NewSetOutputBindingHint(monitor ObjectID, hint *OutputBindingHint) (Command, error) {
	if !monitor.Valid() {
		return nil, ErrInvalidCommandPayload
	}
	return setOutputBindingHintCommand{monitor: monitor, hint: copyOutputBindingHint(hint)}, nil
}
func NewCreateLeaf(screen ObjectID) (Command, error) {
	if !screen.Valid() {
		return nil, ErrInvalidCommandPayload
	}
	return createLeafCommand{screen: screen}, nil
}
func validPlacement(placement Placement) bool {
	return placement >= PlacementLeft && placement <= PlacementBelow
}
func NewSplitLeaf(target ObjectID, placement Placement) (Command, error) {
	if !target.Valid() || !validPlacement(placement) {
		return nil, ErrInvalidCommandPayload
	}
	return splitLeafCommand{target: target, placement: placement}, nil
}
func NewResizeSplit(split ObjectID, ratio SplitRatio) (Command, error) {
	if !split.Valid() || ratio.TenThousandths() < minSplitRatio || ratio.TenThousandths() > maxSplitRatio {
		return nil, ErrInvalidCommandPayload
	}
	return resizeSplitCommand{split: split, ratio: ratio}, nil
}
func NewSetFocusedLeaf(screen, leaf ObjectID) (Command, error) {
	if !screen.Valid() || !leaf.Valid() {
		return nil, ErrInvalidCommandPayload
	}
	return setFocusedLeafCommand{screen: screen, leaf: leaf}, nil
}
func NewCloseLeaf(leaf ObjectID) (Command, error) {
	if !leaf.Valid() {
		return nil, ErrInvalidCommandPayload
	}
	return closeLeafCommand{leaf: leaf}, nil
}
func NewRelativeDestination(target ObjectID, placement Placement) (MoveDestination, error) {
	if !target.Valid() || !validPlacement(placement) {
		return nil, ErrInvalidCommandPayload
	}
	return relativeDestination{target: target, placement: placement}, nil
}
func NewEmptyScreenDestination(screen ObjectID) (MoveDestination, error) {
	if !screen.Valid() {
		return nil, ErrInvalidCommandPayload
	}
	return emptyScreenDestination{screen: screen}, nil
}
func NewMoveSubtree(source ObjectID, destination MoveDestination) (Command, error) {
	if !source.Valid() || destination == nil {
		return nil, ErrInvalidCommandPayload
	}
	switch destination.(type) {
	case relativeDestination, emptyScreenDestination:
	default:
		return nil, ErrInvalidCommandPayload
	}
	return moveSubtreeCommand{source: source, destination: destination}, nil
}
