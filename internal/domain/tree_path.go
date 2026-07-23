package domain

type pathStep struct {
	split *LayoutNode
	first bool
}

type nodeLocation struct {
	monitor int
	screen  int
	node    *LayoutNode
	path    []pathStep
}

type parentStep struct {
	parent *LayoutNode
	first  bool
}

func locateNode(snapshot *Snapshot, id ObjectID) (nodeLocation, bool) {
	for monitorIndex := range snapshot.monitors {
		for screenIndex := range snapshot.monitors[monitorIndex].screens {
			root := snapshot.monitors[monitorIndex].screens[screenIndex].root
			if root == nil {
				continue
			}
			parents := make(map[*LayoutNode]parentStep)
			seen := make(map[*LayoutNode]struct{})
			stack := []*LayoutNode{root}
			for len(stack) > 0 {
				last := len(stack) - 1
				node := stack[last]
				stack = stack[:last]
				if _, ok := seen[node]; ok {
					continue
				}
				seen[node] = struct{}{}
				if node.id == id {
					return nodeLocation{monitor: monitorIndex, screen: screenIndex, node: node, path: buildNodePath(root, node, parents)}, true
				}
				if node.split == nil {
					continue
				}
				parents[node.split.second] = parentStep{parent: node, first: false}
				parents[node.split.first] = parentStep{parent: node, first: true}
				stack = append(stack, node.split.second, node.split.first)
			}
		}
	}
	return nodeLocation{}, false
}

func buildNodePath(root, node *LayoutNode, parents map[*LayoutNode]parentStep) []pathStep {
	var reversed []pathStep
	for node != root {
		step, ok := parents[node]
		if !ok {
			return nil
		}
		reversed = append(reversed, pathStep{split: step.parent, first: step.first})
		node = step.parent
	}
	path := make([]pathStep, len(reversed))
	for index := range reversed {
		path[len(reversed)-1-index] = reversed[index]
	}
	return path
}

func locateScreen(snapshot *Snapshot, id ObjectID) (monitor, screen int, ok bool) {
	for monitorIndex := range snapshot.monitors {
		for screenIndex := range snapshot.monitors[monitorIndex].screens {
			if snapshot.monitors[monitorIndex].screens[screenIndex].id == id {
				return monitorIndex, screenIndex, true
			}
		}
	}
	return 0, 0, false
}

func nodeContains(root *LayoutNode, id ObjectID) bool {
	stack := []*LayoutNode{root}
	for len(stack) > 0 {
		last := len(stack) - 1
		node := stack[last]
		stack = stack[:last]
		if node == nil {
			continue
		}
		if node.id == id {
			return true
		}
		if node.split != nil {
			stack = append(stack, node.split.second, node.split.first)
		}
	}
	return false
}

func firstLeafID(root *LayoutNode) ObjectID {
	stack := []*LayoutNode{root}
	for len(stack) > 0 {
		last := len(stack) - 1
		node := stack[last]
		stack = stack[:last]
		if node == nil {
			continue
		}
		if node.shell != nil {
			return node.id
		}
		stack = append(stack, node.split.second, node.split.first)
	}
	return 0
}

func lastLeafID(root *LayoutNode) ObjectID {
	stack := []*LayoutNode{root}
	for len(stack) > 0 {
		last := len(stack) - 1
		node := stack[last]
		stack = stack[:last]
		if node == nil {
			continue
		}
		if node.shell != nil {
			return node.id
		}
		stack = append(stack, node.split.first, node.split.second)
	}
	return 0
}

func replaceAtPath(screen *Screen, path []pathStep, replacement *LayoutNode) {
	if len(path) == 0 {
		screen.root = replacement
		return
	}
	step := path[len(path)-1]
	if step.first {
		step.split.split.first = replacement
	} else {
		step.split.split.second = replacement
	}
}

type detachment struct {
	node            *LayoutNode
	removedSplitID  ObjectID
	removedAxis     Axis
	promoted        *LayoutNode
	sourceFocus     ObjectID
	normalizationAt *LayoutNode
}

func componentSegments(root *LayoutNode, axis Axis) []*LayoutNode {
	if root == nil {
		return nil
	}
	segments := make([]*LayoutNode, 0)
	stack := []*LayoutNode{root}
	for len(stack) > 0 {
		last := len(stack) - 1
		node := stack[last]
		stack = stack[:last]
		if node.split != nil && node.split.axis == axis {
			stack = append(stack, node.split.second, node.split.first)
			continue
		}
		segments = append(segments, node)
	}
	return segments
}

func sourceSegmentRange(component, source *LayoutNode, axis Axis) (start, end int, ok bool) {
	owned := make(map[*LayoutNode]struct{})
	stack := []*LayoutNode{source}
	for len(stack) > 0 {
		last := len(stack) - 1
		node := stack[last]
		stack = stack[:last]
		owned[node] = struct{}{}
		if node.split != nil {
			stack = append(stack, node.split.second, node.split.first)
		}
	}
	segments := componentSegments(component, axis)
	start = -1
	for index, segment := range segments {
		if _, exists := owned[segment]; !exists {
			if start >= 0 {
				return start, index, true
			}
			continue
		}
		if start < 0 {
			start = index
		}
	}
	if start >= 0 {
		return start, len(segments), true
	}
	return 0, 0, false
}

func structuralNeighbor(segments []*LayoutNode, start, end int) ObjectID {
	if start > 0 {
		return lastLeafID(segments[start-1])
	}
	if end < len(segments) {
		return firstLeafID(segments[end])
	}
	return 0
}

func componentForParent(location nodeLocation) (*LayoutNode, Axis, bool) {
	if len(location.path) == 0 {
		return nil, 0, false
	}
	parentIndex := len(location.path) - 1
	axis := location.path[parentIndex].split.split.axis
	component := location.path[parentIndex].split
	for index := parentIndex - 1; index >= 0; index-- {
		ancestor := location.path[index].split
		if ancestor.split.axis != axis {
			break
		}
		component = ancestor
	}
	return component, axis, true
}

func structuralNeighborForLocation(location nodeLocation) ObjectID {
	component, axis, ok := componentForParent(location)
	if !ok {
		return 0
	}
	segments := componentSegments(component, axis)
	start, end, ok := sourceSegmentRange(component, location.node, axis)
	if !ok {
		return 0
	}
	return structuralNeighbor(segments, start, end)
}

func detachAtPath(screen *Screen, location nodeLocation) detachment {
	result := detachment{node: location.node, sourceFocus: screen.focus}
	if len(location.path) == 0 {
		screen.root = nil
		screen.focus = 0
		return result
	}
	parentIndex := len(location.path) - 1
	parentStep := location.path[parentIndex]
	parent := parentStep.split
	result.removedSplitID = parent.id
	result.removedAxis = parent.split.axis
	if parentStep.first {
		result.promoted = parent.split.second
	} else {
		result.promoted = parent.split.first
	}
	if parentIndex == 0 {
		screen.root = result.promoted
		result.normalizationAt = screen.root
		return result
	}
	grandparentStep := location.path[parentIndex-1]
	if grandparentStep.first {
		grandparentStep.split.split.first = result.promoted
	} else {
		grandparentStep.split.split.second = result.promoted
	}
	result.normalizationAt = grandparentStep.split
	return result
}
