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
