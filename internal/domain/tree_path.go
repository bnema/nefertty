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
