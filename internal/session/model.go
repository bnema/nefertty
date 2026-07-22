package session

// LayoutNode is a candidate node in a screen layout tree.
type LayoutNode struct {
	id    ObjectID
	split *splitNode
	shell *shellNode
}

type splitNode struct {
	axis          Axis
	ratio         SplitRatio
	first, second *LayoutNode
}

type shellNode struct {
	pty ObjectID
}

// Snapshot is the canonical session state. Canonical construction is added with validation.
type Snapshot struct {
	revision uint64
	monitors []Monitor
}

// Revision identifies this snapshot version. Revision monotonicity belongs to P02.
func (s *Snapshot) Revision() uint64 {
	if s == nil {
		return 0
	}
	return s.revision
}

// Monitors returns a copy of the monitor slice.
func (s *Snapshot) Monitors() []Monitor {
	if s == nil {
		return nil
	}
	return append([]Monitor(nil), s.monitors...)
}

// Monitor groups screens under one logical output.
type Monitor struct {
	id                ObjectID
	screens           []Screen
	activeScreen      ObjectID
	outputBindingHint *OutputBindingHint
}

// Screen contains one layout tree and its focused leaf.
type Screen struct {
	id    ObjectID
	root  *LayoutNode
	focus ObjectID
}

// OutputFingerprint describes a physical output without making it authoritative.
type OutputFingerprint struct {
	make, model, serial string
}

// OutputBindingHint describes the preferred output for a logical monitor.
type OutputBindingHint struct {
	fingerprint *OutputFingerprint
	connector   string
}

func NewShellNode(id, pty ObjectID) *LayoutNode {
	return &LayoutNode{id: id, shell: &shellNode{pty: pty}}
}

func NewSplitNode(id ObjectID, axis Axis, ratio SplitRatio, first, second *LayoutNode) *LayoutNode {
	return &LayoutNode{
		id: id,
		split: &splitNode{
			axis: axis, ratio: ratio, first: first, second: second,
		},
	}
}

func NewScreen(id ObjectID, root *LayoutNode, focus ObjectID) Screen {
	return Screen{id: id, root: root, focus: focus}
}

func NewMonitor(id ObjectID, screens []Screen, activeScreen ObjectID, hint *OutputBindingHint) Monitor {
	return Monitor{
		id:                id,
		screens:           append([]Screen(nil), screens...),
		activeScreen:      activeScreen,
		outputBindingHint: copyOutputBindingHint(hint),
	}
}

func NewOutputFingerprint(make, model, serial string) *OutputFingerprint {
	return &OutputFingerprint{make: make, model: model, serial: serial}
}

func NewOutputBindingHint(fingerprint *OutputFingerprint, connector string) *OutputBindingHint {
	return &OutputBindingHint{fingerprint: copyOutputFingerprint(fingerprint), connector: connector}
}

func (m Monitor) ID() ObjectID { return m.id }

func (m Monitor) Screens() []Screen { return append([]Screen(nil), m.screens...) }

func (m Monitor) ActiveScreen() ObjectID { return m.activeScreen }

func (m Monitor) OutputBindingHint() *OutputBindingHint {
	return copyOutputBindingHint(m.outputBindingHint)
}

func (s Screen) ID() ObjectID { return s.id }

func (s Screen) Root() *LayoutNode { return s.root }

func (s Screen) Focus() ObjectID { return s.focus }

func (h *OutputBindingHint) Fingerprint() *OutputFingerprint {
	if h == nil {
		return nil
	}
	return copyOutputFingerprint(h.fingerprint)
}

func (h *OutputBindingHint) Connector() string {
	if h == nil {
		return ""
	}
	return h.connector
}

func (f *OutputFingerprint) Make() string {
	if f == nil {
		return ""
	}
	return f.make
}

func (f *OutputFingerprint) Model() string {
	if f == nil {
		return ""
	}
	return f.model
}

func (f *OutputFingerprint) Serial() string {
	if f == nil {
		return ""
	}
	return f.serial
}

func copyOutputBindingHint(hint *OutputBindingHint) *OutputBindingHint {
	if hint == nil {
		return nil
	}
	return &OutputBindingHint{
		fingerprint: copyOutputFingerprint(hint.fingerprint),
		connector:   hint.connector,
	}
}

func copyOutputFingerprint(fingerprint *OutputFingerprint) *OutputFingerprint {
	if fingerprint == nil {
		return nil
	}
	copied := *fingerprint
	return &copied
}
