package session

import (
	"fmt"
	"strings"
)

// ValidationCode identifies a canonical snapshot invariant violation.
type ValidationCode string

const (
	ValidationZeroID                ValidationCode = "zero_id"
	ValidationDuplicateID           ValidationCode = "duplicate_id"
	ValidationActiveScreenNotOwned  ValidationCode = "active_screen_not_owned"
	ValidationEmptyScreenHasFocus   ValidationCode = "empty_screen_has_focus"
	ValidationNonEmptyScreenNoFocus ValidationCode = "non_empty_screen_no_focus"
	ValidationFocusNotOwned         ValidationCode = "focus_not_owned"
	ValidationFocusNotShell         ValidationCode = "focus_not_shell"
	ValidationInvalidNodeKind       ValidationCode = "invalid_node_kind"
	ValidationInvalidSplitAxis      ValidationCode = "invalid_split_axis"
	ValidationInvalidSplitRatio     ValidationCode = "invalid_split_ratio"
	ValidationNilSplitChild         ValidationCode = "nil_split_child"
	ValidationDuplicateSplitChild   ValidationCode = "duplicate_split_child"
	ValidationAliasedNode           ValidationCode = "aliased_node"
	ValidationCycle                 ValidationCode = "cycle"
	ValidationZeroPTY               ValidationCode = "zero_pty"
)

// ValidationError identifies one invariant violation and its location.
type ValidationError struct {
	Code                  ValidationCode
	Monitor, Screen, Node ObjectID
	Related               ObjectID
}

// ValidationErrors is returned by NewSnapshot when its candidate is invalid.
type ValidationErrors []ValidationError

func (errs ValidationErrors) Error() string {
	if len(errs) == 0 {
		return "snapshot validation failed"
	}
	parts := make([]string, len(errs))
	for i, err := range errs {
		parts[i] = fmt.Sprintf("%s(monitor=%d,screen=%d,node=%d,related=%d)", err.Code, err.Monitor, err.Screen, err.Node, err.Related)
	}
	return "snapshot validation failed: " + strings.Join(parts, ", ")
}

type nodeValidationFrame struct {
	node    *LayoutNode
	leaving bool
}

type nodeInfo struct{ shell bool }

// Validate reports every invariant violation in stable monitor, screen, and
// depth-first order. It never changes snapshot or any value reachable from it.
func Validate(snapshot *Snapshot) []ValidationError {
	if snapshot == nil {
		return nil
	}

	var errs []ValidationError
	add := func(code ValidationCode, monitor, screen, node, related ObjectID) {
		errs = append(errs, ValidationError{Code: code, Monitor: monitor, Screen: screen, Node: node, Related: related})
	}
	registered := make(map[ObjectID]struct{})
	register := func(id, monitor, screen, node ObjectID) {
		if !id.Valid() {
			add(ValidationZeroID, monitor, screen, node, 0)
			return
		}
		if _, exists := registered[id]; exists {
			add(ValidationDuplicateID, monitor, screen, node, id)
			return
		}
		registered[id] = struct{}{}
	}

	for _, monitor := range snapshot.monitors {
		register(monitor.id, monitor.id, 0, 0)
		ownedScreens := make(map[ObjectID]struct{}, len(monitor.screens))

		for _, screen := range monitor.screens {
			register(screen.id, monitor.id, screen.id, 0)
			if screen.id.Valid() {
				ownedScreens[screen.id] = struct{}{}
			}

			nodes := make(map[ObjectID]nodeInfo)
			if screen.root != nil {
				active := make(map[*LayoutNode]struct{})
				visited := make(map[*LayoutNode]struct{})
				stack := []nodeValidationFrame{{node: screen.root}}
				for len(stack) != 0 {
					last := len(stack) - 1
					frame := stack[last]
					stack = stack[:last]
					if frame.leaving {
						delete(active, frame.node)
						continue
					}

					node := frame.node
					if _, exists := active[node]; exists {
						add(ValidationCycle, monitor.id, screen.id, node.id, 0)
						continue
					}
					if _, exists := visited[node]; exists {
						add(ValidationAliasedNode, monitor.id, screen.id, node.id, 0)
						continue
					}
					visited[node] = struct{}{}
					active[node] = struct{}{}
					stack = append(stack, nodeValidationFrame{node: node, leaving: true})

					register(node.id, monitor.id, screen.id, node.id)
					hasSplit, hasShell := node.split != nil, node.shell != nil
					if hasSplit == hasShell {
						add(ValidationInvalidNodeKind, monitor.id, screen.id, node.id, 0)
						continue
					}
					if hasShell {
						if node.id.Valid() {
							nodes[node.id] = nodeInfo{shell: true}
						}
						if !node.shell.pty.Valid() {
							add(ValidationZeroPTY, monitor.id, screen.id, node.id, 0)
						} else {
							register(node.shell.pty, monitor.id, screen.id, node.id)
						}
						continue
					}

					if node.id.Valid() {
						nodes[node.id] = nodeInfo{}
					}
					split := node.split
					if split.axis != AxisHorizontal && split.axis != AxisVertical {
						add(ValidationInvalidSplitAxis, monitor.id, screen.id, node.id, 0)
					}
					ratio := split.ratio.TenThousandths()
					if ratio < minSplitRatio || ratio > maxSplitRatio {
						add(ValidationInvalidSplitRatio, monitor.id, screen.id, node.id, 0)
					}
					if split.first == nil {
						add(ValidationNilSplitChild, monitor.id, screen.id, node.id, 0)
					}
					if split.second == nil {
						add(ValidationNilSplitChild, monitor.id, screen.id, node.id, 0)
					}
					if split.first != nil && split.second != nil {
						if split.first == split.second || split.first.id == split.second.id {
							add(ValidationDuplicateSplitChild, monitor.id, screen.id, node.id, split.first.id)
						}
						if split.first == split.second {
							stack = append(stack, nodeValidationFrame{node: split.first})
							continue
						}
					}
					if split.second != nil {
						stack = append(stack, nodeValidationFrame{node: split.second})
					}
					if split.first != nil {
						stack = append(stack, nodeValidationFrame{node: split.first})
					}
				}
			}

			if screen.root == nil {
				if screen.focus.Valid() {
					add(ValidationEmptyScreenHasFocus, monitor.id, screen.id, 0, screen.focus)
				}
			} else if !screen.focus.Valid() {
				add(ValidationNonEmptyScreenNoFocus, monitor.id, screen.id, 0, 0)
			} else if info, exists := nodes[screen.focus]; !exists {
				add(ValidationFocusNotOwned, monitor.id, screen.id, 0, screen.focus)
			} else if !info.shell {
				add(ValidationFocusNotShell, monitor.id, screen.id, screen.focus, 0)
			}
		}

		if !monitor.activeScreen.Valid() {
			add(ValidationActiveScreenNotOwned, monitor.id, 0, 0, 0)
		} else if _, exists := ownedScreens[monitor.activeScreen]; !exists {
			add(ValidationActiveScreenNotOwned, monitor.id, 0, 0, monitor.activeScreen)
		}
	}
	return errs
}

// NewSnapshot validates its candidate before returning an independent private copy.
func NewSnapshot(revision uint64, monitors []Monitor) (*Snapshot, error) {
	candidate := &Snapshot{revision: revision, monitors: monitors}
	if errs := Validate(candidate); len(errs) != 0 {
		return nil, ValidationErrors(errs)
	}
	return cloneSnapshot(candidate), nil
}

func cloneSnapshot(snapshot *Snapshot) *Snapshot {
	copied := &Snapshot{revision: snapshot.revision, monitors: make([]Monitor, len(snapshot.monitors))}
	for i := range snapshot.monitors {
		sourceMonitor := &snapshot.monitors[i]
		destinationMonitor := &copied.monitors[i]
		*destinationMonitor = Monitor{
			id:                sourceMonitor.id,
			activeScreen:      sourceMonitor.activeScreen,
			outputBindingHint: copyOutputBindingHint(sourceMonitor.outputBindingHint),
			screens:           make([]Screen, len(sourceMonitor.screens)),
		}
		for j := range sourceMonitor.screens {
			sourceScreen := &sourceMonitor.screens[j]
			destinationScreen := &destinationMonitor.screens[j]
			*destinationScreen = Screen{id: sourceScreen.id, focus: sourceScreen.focus, root: cloneLayoutTree(sourceScreen.root)}
		}
	}
	return copied
}

func cloneLayoutTree(root *LayoutNode) *LayoutNode {
	if root == nil {
		return nil
	}
	copies := map[*LayoutNode]*LayoutNode{root: {id: root.id}}
	stack := []*LayoutNode{root}
	for len(stack) != 0 {
		last := len(stack) - 1
		source := stack[last]
		stack = stack[:last]
		destination := copies[source]
		if source.shell != nil {
			destination.shell = &shellNode{pty: source.shell.pty}
			continue
		}
		destination.split = &splitNode{axis: source.split.axis, ratio: source.split.ratio}
		for _, child := range []*LayoutNode{source.split.first, source.split.second} {
			if child == nil {
				continue
			}
			childCopy, exists := copies[child]
			if !exists {
				childCopy = &LayoutNode{id: child.id}
				copies[child] = childCopy
				stack = append(stack, child)
			}
			if child == source.split.first {
				destination.split.first = childCopy
			} else {
				destination.split.second = childCopy
			}
		}
	}
	return copies[root]
}
