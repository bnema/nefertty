package domain

type componentFrame struct {
	node    *LayoutNode
	visited bool
}

func equalizedRatio(first, total uint64) SplitRatio {
	scaled := first * 10_000
	quotient, remainder := scaled/total, scaled%total
	twice := remainder * 2
	if twice > total || twice == total && quotient%2 == 1 {
		quotient++
	}
	if quotient < 1 {
		quotient = 1
	}
	if quotient > 9_999 {
		quotient = 9_999
	}
	return SplitRatio(quotient)
}

func normalizeComponent(root *LayoutNode, axis Axis) {
	if root == nil || root.split == nil || root.split.axis != axis {
		return
	}
	counts := make(map[*LayoutNode]uint64)
	postorder := make([]*LayoutNode, 0)
	stack := []componentFrame{{node: root}}
	for len(stack) > 0 {
		last := len(stack) - 1
		frame := stack[last]
		stack = stack[:last]
		node := frame.node
		if node.split == nil || node.split.axis != axis {
			counts[node] = 1
			continue
		}
		if frame.visited {
			counts[node] = counts[node.split.first] + counts[node.split.second]
			postorder = append(postorder, node)
			continue
		}
		stack = append(stack,
			componentFrame{node: node, visited: true},
			componentFrame{node: node.split.second},
			componentFrame{node: node.split.first},
		)
	}
	for _, node := range postorder {
		node.split.ratio = equalizedRatio(counts[node.split.first], counts[node])
	}
}

func normalizeChangedPath(root *LayoutNode, path []pathStep, axis Axis) {
	component := root
	for _, step := range path {
		if step.first {
			component = step.split.split.first
		} else {
			component = step.split.split.second
		}
	}
	for index := len(path) - 1; index >= 0; index-- {
		ancestor := path[index].split
		if ancestor.split.axis != axis {
			break
		}
		component = ancestor
	}
	normalizeComponent(component, axis)
}

func pathToPointer(root, target *LayoutNode) ([]pathStep, bool) {
	if root == nil || target == nil {
		return nil, false
	}
	parents := make(map[*LayoutNode]parentStep)
	stack := []*LayoutNode{root}
	for len(stack) > 0 {
		last := len(stack) - 1
		node := stack[last]
		stack = stack[:last]
		if node == target {
			return buildNodePath(root, node, parents), true
		}
		if node.split == nil {
			continue
		}
		parents[node.split.second] = parentStep{parent: node, first: false}
		parents[node.split.first] = parentStep{parent: node, first: true}
		stack = append(stack, node.split.second, node.split.first)
	}
	return nil, false
}

func componentRootContaining(root, member *LayoutNode, axis Axis) *LayoutNode {
	if member == nil || member.split == nil || member.split.axis != axis {
		return nil
	}
	path, ok := pathToPointer(root, member)
	if !ok {
		return nil
	}
	componentRoot := member
	for index := len(path) - 1; index >= 0; index-- {
		ancestor := path[index].split
		if ancestor.split.axis != axis {
			break
		}
		componentRoot = ancestor
	}
	return componentRoot
}

func normalizeAffectedAfterDetach(root *LayoutNode, detached detachment) {
	if root == nil || detached.promoted == nil {
		return
	}
	removedComponentRoot := componentRootContaining(root, detached.normalizationAt, detached.removedAxis)
	normalizeComponent(removedComponentRoot, detached.removedAxis)
	if detached.promoted.split == nil {
		return
	}
	if detached.promoted.split.axis == detached.removedAxis {
		promotedComponentRoot := componentRootContaining(root, detached.promoted, detached.removedAxis)
		normalizeComponent(promotedComponentRoot, detached.removedAxis)
		return
	}
	path, ok := pathToPointer(root, detached.promoted)
	if !ok || len(path) == 0 || path[len(path)-1].split.split.axis != detached.promoted.split.axis {
		return
	}
	mergedComponentRoot := componentRootContaining(root, detached.promoted, detached.promoted.split.axis)
	normalizeComponent(mergedComponentRoot, detached.promoted.split.axis)
}
