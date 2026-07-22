package session

func (n *LayoutNode) ID() ObjectID {
	if n == nil {
		return 0
	}
	return n.id
}

func (n *LayoutNode) IsShell() bool { return n != nil && n.shell != nil }

func (n *LayoutNode) PTY() ObjectID {
	if n == nil || n.shell == nil {
		return 0
	}
	return n.shell.pty
}

func (n *LayoutNode) Axis() Axis {
	if n == nil || n.split == nil {
		return 0
	}
	return n.split.axis
}

func (n *LayoutNode) Ratio() SplitRatio {
	if n == nil || n.split == nil {
		return 0
	}
	return n.split.ratio
}

func (n *LayoutNode) Children() (first, second *LayoutNode) {
	if n == nil || n.split == nil {
		return nil, nil
	}
	return n.split.first, n.split.second
}

// FindNode returns the layout node with id, if it is present in the snapshot.
func (s *Snapshot) FindNode(id ObjectID) (*LayoutNode, bool) {
	if s == nil || !id.Valid() {
		return nil, false
	}
	for _, monitor := range s.monitors {
		for _, screen := range monitor.screens {
			stack := []*LayoutNode{screen.root}
			seen := make(map[*LayoutNode]struct{})
			for len(stack) != 0 {
				last := len(stack) - 1
				node := stack[last]
				stack = stack[:last]
				if node == nil {
					continue
				}
				if _, exists := seen[node]; exists {
					continue
				}
				seen[node] = struct{}{}
				if node.id == id {
					return node, true
				}
				if node.split != nil {
					stack = append(stack, node.split.second, node.split.first)
				}
			}
		}
	}
	return nil, false
}

// FindParent returns the direct split parent of child, if present.
func (s *Snapshot) FindParent(child ObjectID) (*LayoutNode, bool) {
	if s == nil || !child.Valid() {
		return nil, false
	}
	for _, monitor := range s.monitors {
		for _, screen := range monitor.screens {
			stack := []*LayoutNode{screen.root}
			seen := make(map[*LayoutNode]struct{})
			for len(stack) != 0 {
				last := len(stack) - 1
				node := stack[last]
				stack = stack[:last]
				if node == nil {
					continue
				}
				if _, exists := seen[node]; exists {
					continue
				}
				seen[node] = struct{}{}
				if node.split == nil {
					continue
				}
				if node.split.first != nil && node.split.first.id == child || node.split.second != nil && node.split.second.id == child {
					return node, true
				}
				stack = append(stack, node.split.second, node.split.first)
			}
		}
	}
	return nil, false
}

// LeavesDepthFirst returns shell nodes in monitor, screen, and depth-first order.
func (s *Snapshot) LeavesDepthFirst() []*LayoutNode {
	if s == nil {
		return nil
	}
	var leaves []*LayoutNode
	for _, monitor := range s.monitors {
		for _, screen := range monitor.screens {
			stack := []*LayoutNode{screen.root}
			seen := make(map[*LayoutNode]struct{})
			for len(stack) != 0 {
				last := len(stack) - 1
				node := stack[last]
				stack = stack[:last]
				if node == nil {
					continue
				}
				if _, exists := seen[node]; exists {
					continue
				}
				seen[node] = struct{}{}
				if node.shell != nil {
					leaves = append(leaves, node)
					continue
				}
				if node.split != nil {
					stack = append(stack, node.split.second, node.split.first)
				}
			}
		}
	}
	return leaves
}
