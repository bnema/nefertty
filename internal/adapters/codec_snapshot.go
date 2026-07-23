package adapters

import (
	"math"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
)

func encodeSnapshot(snapshot *domain.Snapshot) ([]byte, error) {
	if snapshot == nil || len(domain.Validate(snapshot)) != 0 {
		return nil, corruptError()
	}
	monitors := snapshot.Monitors()
	if len(monitors) > math.MaxUint32 {
		return nil, ports.NewError(ports.LimitExceeded, nil)
	}
	writer := &codecWriter{}
	if err := writer.u64(snapshot.Revision()); err != nil {
		return nil, err
	}
	if err := writer.u32(uint32(len(monitors))); err != nil {
		return nil, err
	}
	for _, monitor := range monitors {
		if err := encodeMonitor(writer, monitor); err != nil {
			return nil, err
		}
	}
	return encodeEnvelope(kindSnapshot, writer.data)
}

func encodeMonitor(writer *codecWriter, monitor domain.Monitor) error {
	if err := writer.u64(uint64(monitor.ID())); err != nil {
		return err
	}
	screens := monitor.Screens()
	if len(screens) > math.MaxUint32 {
		return ports.NewError(ports.LimitExceeded, nil)
	}
	if err := writer.u32(uint32(len(screens))); err != nil {
		return err
	}
	for _, screen := range screens {
		if err := writer.u64(uint64(screen.ID())); err != nil {
			return err
		}
		if err := encodeTree(writer, screen.Root()); err != nil {
			return err
		}
		if err := writer.u64(uint64(screen.Focus())); err != nil {
			return err
		}
	}
	if err := writer.u64(uint64(monitor.ActiveScreen())); err != nil {
		return err
	}
	return encodeBinding(writer, monitor.OutputBindingHint())
}

func encodeBinding(writer *codecWriter, hint *domain.OutputBindingHint) error {
	if hint == nil {
		return writer.u8(0)
	}
	if err := writer.u8(1); err != nil {
		return err
	}
	fingerprint := hint.Fingerprint()
	if fingerprint == nil {
		if err := writer.u8(0); err != nil {
			return err
		}
	} else {
		if err := writer.u8(1); err != nil {
			return err
		}
		if err := writer.string(fingerprint.Make()); err != nil {
			return err
		}
		if err := writer.string(fingerprint.Model()); err != nil {
			return err
		}
		if err := writer.string(fingerprint.Serial()); err != nil {
			return err
		}
	}
	return writer.string(hint.Connector())
}

type treeFrame struct {
	node  *domain.LayoutNode
	depth int
}

func encodeTree(writer *codecWriter, root *domain.LayoutNode) error {
	if root == nil {
		return writer.u8(0)
	}
	count, err := countTreeNodes(root)
	if err != nil {
		return err
	}
	if err := writer.u8(1); err != nil {
		return err
	}
	if err := writer.u32(count); err != nil {
		return err
	}
	stack := []treeFrame{{node: root, depth: 1}}
	for len(stack) != 0 {
		last := len(stack) - 1
		frame := stack[last]
		stack = stack[:last]
		if frame.depth > maxTreeDepth {
			return ports.NewError(ports.LimitExceeded, nil)
		}
		if err := writer.u64(uint64(frame.node.ID())); err != nil {
			return err
		}
		if frame.node.IsShell() {
			if err := writer.u8(1); err != nil {
				return err
			}
			if err := writer.u64(uint64(frame.node.PTY())); err != nil {
				return err
			}
			continue
		}
		first, second := frame.node.Children()
		if first == nil || second == nil {
			return corruptError()
		}
		axis := frame.node.Axis()
		if axis != domain.AxisHorizontal && axis != domain.AxisVertical {
			return corruptError()
		}
		if err := writer.u8(2); err != nil {
			return err
		}
		if err := writer.u8(uint8(axis)); err != nil {
			return err
		}
		if err := writer.u16(frame.node.Ratio().TenThousandths()); err != nil {
			return err
		}
		stack = append(stack, treeFrame{node: second, depth: frame.depth + 1}, treeFrame{node: first, depth: frame.depth + 1})
	}
	return nil
}

func countTreeNodes(root *domain.LayoutNode) (uint32, error) {
	var count uint64
	stack := []treeFrame{{node: root, depth: 1}}
	for len(stack) != 0 {
		last := len(stack) - 1
		frame := stack[last]
		stack = stack[:last]
		if frame.node == nil {
			return 0, corruptError()
		}
		if frame.depth > maxTreeDepth {
			return 0, ports.NewError(ports.LimitExceeded, nil)
		}
		count++
		if count > math.MaxUint32 {
			return 0, ports.NewError(ports.LimitExceeded, nil)
		}
		if !frame.node.IsShell() {
			first, second := frame.node.Children()
			stack = append(stack, treeFrame{node: second, depth: frame.depth + 1}, treeFrame{node: first, depth: frame.depth + 1})
		}
	}
	return uint32(count), nil
}

func decodeSnapshot(data []byte) (*domain.Snapshot, error) {
	payload, err := decodeEnvelope(kindSnapshot, data)
	if err != nil {
		return nil, err
	}
	reader := &codecReader{data: payload}
	if err := reader.reserveBytes(snapshotAllocationBytes); err != nil {
		return nil, err
	}
	revision, err := reader.u64()
	if err != nil {
		return nil, err
	}
	monitorCount, err := reader.count(21, monitorAllocationBytes)
	if err != nil {
		return nil, err
	}
	monitors := make([]domain.Monitor, 0, int(monitorCount))
	for index := uint32(0); index < monitorCount; index++ {
		monitor, decodeErr := decodeMonitor(reader)
		if decodeErr != nil {
			return nil, decodeErr
		}
		monitors = append(monitors, monitor)
	}
	if !reader.done() {
		return nil, corruptError()
	}
	snapshot, err := domain.NewSnapshot(revision, monitors)
	if err != nil {
		return nil, corruptError()
	}
	return snapshot, nil
}

func decodeMonitor(reader *codecReader) (domain.Monitor, error) {
	id, err := reader.u64()
	if err != nil {
		return domain.Monitor{}, err
	}
	screenCount, err := reader.count(17, screenAllocationBytes)
	if err != nil {
		return domain.Monitor{}, err
	}
	screens := make([]domain.Screen, 0, int(screenCount))
	for index := uint32(0); index < screenCount; index++ {
		screenID, decodeErr := reader.u64()
		if decodeErr != nil {
			return domain.Monitor{}, decodeErr
		}
		root, decodeErr := decodeTree(reader)
		if decodeErr != nil {
			return domain.Monitor{}, decodeErr
		}
		focus, decodeErr := reader.u64()
		if decodeErr != nil {
			return domain.Monitor{}, decodeErr
		}
		screens = append(screens, domain.NewScreen(domain.ObjectID(screenID), root, domain.ObjectID(focus)))
	}
	active, err := reader.u64()
	if err != nil {
		return domain.Monitor{}, err
	}
	hint, err := decodeBinding(reader)
	if err != nil {
		return domain.Monitor{}, err
	}
	return domain.NewMonitor(domain.ObjectID(id), screens, domain.ObjectID(active), hint), nil
}

func decodeBinding(reader *codecReader) (*domain.OutputBindingHint, error) {
	present, err := reader.u8()
	if err != nil {
		return nil, err
	}
	if present == 0 {
		return nil, nil
	}
	if present != 1 {
		return nil, corruptError()
	}
	if err := reader.reserveBytes(bindingAllocationBytes); err != nil {
		return nil, err
	}
	fingerprintPresent, err := reader.u8()
	if err != nil {
		return nil, err
	}
	var fingerprint *domain.OutputFingerprint
	switch fingerprintPresent {
	case 0:
	case 1:
		if err := reader.reserveBytes(fingerprintAllocationBytes); err != nil {
			return nil, err
		}
		makeValue, readErr := reader.string()
		if readErr != nil {
			return nil, readErr
		}
		model, readErr := reader.string()
		if readErr != nil {
			return nil, readErr
		}
		serial, readErr := reader.string()
		if readErr != nil {
			return nil, readErr
		}
		fingerprint = domain.NewOutputFingerprint(makeValue, model, serial)
	default:
		return nil, corruptError()
	}
	connector, err := reader.string()
	if err != nil {
		return nil, err
	}
	return domain.NewOutputBindingHint(fingerprint, connector), nil
}

type decodedNode struct {
	id    domain.ObjectID
	shell bool
	pty   domain.ObjectID
	axis  domain.Axis
	ratio domain.SplitRatio
}

func decodeTree(reader *codecReader) (*domain.LayoutNode, error) {
	present, err := reader.u8()
	if err != nil {
		return nil, err
	}
	if present == 0 {
		return nil, nil
	}
	if present != 1 {
		return nil, corruptError()
	}
	count, err := reader.count(12, treeNodeAllocationBytes)
	if err != nil {
		return nil, err
	}
	if count == 0 {
		return nil, corruptError()
	}
	nodes := make([]decodedNode, 0, int(count))
	depths := []int{1}
	for index := uint32(0); index < count; index++ {
		if len(depths) == 0 {
			return nil, corruptError()
		}
		last := len(depths) - 1
		depth := depths[last]
		depths = depths[:last]
		if depth > maxTreeDepth {
			return nil, ports.NewError(ports.LimitExceeded, nil)
		}
		id, readErr := reader.u64()
		if readErr != nil {
			return nil, readErr
		}
		kind, readErr := reader.u8()
		if readErr != nil {
			return nil, readErr
		}
		node := decodedNode{id: domain.ObjectID(id)}
		switch kind {
		case 1:
			pty, ptyErr := reader.u64()
			if ptyErr != nil {
				return nil, ptyErr
			}
			node.shell, node.pty = true, domain.ObjectID(pty)
		case 2:
			axis, axisErr := reader.u8()
			if axisErr != nil {
				return nil, axisErr
			}
			if axis > uint8(domain.AxisVertical) {
				return nil, corruptError()
			}
			ratioValue, ratioErr := reader.u16()
			if ratioErr != nil {
				return nil, ratioErr
			}
			ratio, ratioErr := domain.NewSplitRatio(ratioValue)
			if ratioErr != nil {
				return nil, corruptError()
			}
			node.axis, node.ratio = domain.Axis(axis), ratio
			depths = append(depths, depth+1, depth+1)
		default:
			return nil, corruptError()
		}
		nodes = append(nodes, node)
		if index+1 < count && len(depths) == 0 {
			return nil, corruptError()
		}
	}
	if len(depths) != 0 {
		return nil, corruptError()
	}
	return buildTree(nodes)
}

func buildTree(nodes []decodedNode) (*domain.LayoutNode, error) {
	built := make([]*domain.LayoutNode, 0, len(nodes))
	for index := len(nodes) - 1; index >= 0; index-- {
		item := nodes[index]
		if item.shell {
			built = append(built, domain.NewShellNode(item.id, item.pty))
			continue
		}
		if len(built) < 2 {
			return nil, corruptError()
		}
		first := built[len(built)-1]
		second := built[len(built)-2]
		built = built[:len(built)-2]
		built = append(built, domain.NewSplitNode(item.id, item.axis, item.ratio, first, second))
	}
	if len(built) != 1 {
		return nil, corruptError()
	}
	return built[0], nil
}
