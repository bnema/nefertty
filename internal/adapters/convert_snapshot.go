package adapters

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"math"

	"github.com/bnema/nefertty/internal/adapters/sessionproto"
	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
	"google.golang.org/protobuf/proto"
)

const snapshotProtoRecursionLimit = 2*maxTreeDepth + 16

var (
	errInvalidProtocolSnapshot = errors.New("invalid protocol snapshot")
	errSnapshotDigest          = errors.New("snapshot digest mismatch")
	errSnapshotOrder           = errors.New("snapshot chunks out of order")
	errSnapshotIncomplete      = errors.New("snapshot is incomplete")
	errSnapshotTooLarge        = errors.New("snapshot exceeds wire size limit")
	errSnapshotTooDeep         = errors.New("snapshot exceeds tree depth limit")
)

func snapshotToProto(snapshot *domain.Snapshot) (*sessionproto.Snapshot, error) {
	if snapshot == nil || len(domain.Validate(snapshot)) != 0 {
		return nil, ports.NewRuntimeError(ports.RuntimeInvariant, errInvalidProtocolSnapshot)
	}

	wire := &sessionproto.Snapshot{Revision: snapshot.Revision()}
	monitors := snapshot.Monitors()
	wire.Monitors = make([]*sessionproto.Monitor, 0, len(monitors))
	for _, monitor := range monitors {
		converted := &sessionproto.Monitor{
			Id:                uint64(monitor.ID()),
			ActiveScreenId:    uint64(monitor.ActiveScreen()),
			OutputBindingHint: bindingHintToProto(monitor.OutputBindingHint()),
		}
		screens := monitor.Screens()
		converted.Screens = make([]*sessionproto.Screen, 0, len(screens))
		for _, screen := range screens {
			root, err := layoutNodeToProto(screen.Root())
			if err != nil {
				return nil, err
			}
			converted.Screens = append(converted.Screens, &sessionproto.Screen{
				Id:      uint64(screen.ID()),
				Root:    root,
				FocusId: uint64(screen.Focus()),
			})
		}
		wire.Monitors = append(wire.Monitors, converted)
	}
	if proto.Size(wire) > ports.MaxSnapshotWireBytes {
		return nil, ports.NewRuntimeError(ports.RuntimeOverflow, errSnapshotTooLarge)
	}
	return wire, nil
}

func snapshotFromProto(wire *sessionproto.Snapshot) (*domain.Snapshot, error) {
	if wire == nil {
		return nil, snapshotProtocolError(errInvalidProtocolSnapshot)
	}
	if proto.Size(wire) > ports.MaxSnapshotWireBytes {
		return nil, ports.NewRuntimeError(ports.RuntimeOverflow, errSnapshotTooLarge)
	}

	monitors := make([]domain.Monitor, 0, len(wire.Monitors))
	for _, monitor := range wire.Monitors {
		if monitor == nil {
			return nil, snapshotProtocolError(errInvalidProtocolSnapshot)
		}
		screens := make([]domain.Screen, 0, len(monitor.Screens))
		for _, screen := range monitor.Screens {
			if screen == nil {
				return nil, snapshotProtocolError(errInvalidProtocolSnapshot)
			}
			root, err := layoutNodeFromProto(screen.Root)
			if err != nil {
				return nil, err
			}
			screens = append(screens, domain.NewScreen(
				domain.ObjectID(screen.Id),
				root,
				domain.ObjectID(screen.FocusId),
			))
		}
		monitors = append(monitors, domain.NewMonitor(
			domain.ObjectID(monitor.Id),
			screens,
			domain.ObjectID(monitor.ActiveScreenId),
			bindingHintFromProto(monitor.OutputBindingHint),
		))
	}
	snapshot, err := domain.NewSnapshot(wire.Revision, monitors)
	if err != nil {
		return nil, snapshotProtocolError(err)
	}
	return snapshot, nil
}

func bindingHintToProto(hint *domain.OutputBindingHint) *sessionproto.OutputBindingHint {
	if hint == nil {
		return nil
	}
	wire := &sessionproto.OutputBindingHint{Connector: []byte(hint.Connector())}
	if fingerprint := hint.Fingerprint(); fingerprint != nil {
		wire.Fingerprint = &sessionproto.OutputFingerprint{
			Make:   []byte(fingerprint.Make()),
			Model:  []byte(fingerprint.Model()),
			Serial: []byte(fingerprint.Serial()),
		}
	}
	return wire
}

type layoutToProtoFrame struct {
	source      *domain.LayoutNode
	destination *sessionproto.LayoutNode
	depth       int
}

func layoutNodeToProto(root *domain.LayoutNode) (*sessionproto.LayoutNode, error) {
	if root == nil {
		return nil, nil
	}
	wire := &sessionproto.LayoutNode{}
	seen := make(map[*domain.LayoutNode]struct{})
	stack := []layoutToProtoFrame{{source: root, destination: wire, depth: 1}}
	for len(stack) != 0 {
		last := len(stack) - 1
		frame := stack[last]
		stack = stack[:last]
		if frame.source == nil {
			return nil, ports.NewRuntimeError(ports.RuntimeInvariant, errInvalidProtocolSnapshot)
		}
		if frame.depth > maxTreeDepth {
			return nil, ports.NewRuntimeError(ports.RuntimeOverflow, errSnapshotTooDeep)
		}
		if _, exists := seen[frame.source]; exists {
			return nil, ports.NewRuntimeError(ports.RuntimeInvariant, errInvalidProtocolSnapshot)
		}
		seen[frame.source] = struct{}{}
		frame.destination.Id = uint64(frame.source.ID())
		if frame.source.IsShell() {
			frame.destination.Node = &sessionproto.LayoutNode_Shell{Shell: &sessionproto.ShellNode{PtyId: uint64(frame.source.PTY())}}
			continue
		}
		first, second := frame.source.Children()
		if first == nil || second == nil {
			return nil, ports.NewRuntimeError(ports.RuntimeInvariant, errInvalidProtocolSnapshot)
		}
		axis, err := axisToProto(frame.source.Axis())
		if err != nil {
			return nil, err
		}
		split := &sessionproto.SplitNode{
			Axis:                axis,
			RatioTenThousandths: uint32(frame.source.Ratio().TenThousandths()),
			First:               &sessionproto.LayoutNode{},
			Second:              &sessionproto.LayoutNode{},
		}
		frame.destination.Node = &sessionproto.LayoutNode_Split{Split: split}
		stack = append(stack,
			layoutToProtoFrame{source: second, destination: split.Second, depth: frame.depth + 1},
			layoutToProtoFrame{source: first, destination: split.First, depth: frame.depth + 1},
		)
	}
	return wire, nil
}

func axisToProto(axis domain.Axis) (sessionproto.PlacementAxis, error) {
	switch axis {
	case domain.AxisHorizontal:
		return sessionproto.PlacementAxis_PLACEMENT_AXIS_HORIZONTAL, nil
	case domain.AxisVertical:
		return sessionproto.PlacementAxis_PLACEMENT_AXIS_VERTICAL, nil
	default:
		return 0, ports.NewRuntimeError(ports.RuntimeInvariant, errInvalidProtocolSnapshot)
	}
}

func layoutNodeFromProto(root *sessionproto.LayoutNode) (*domain.LayoutNode, error) {
	if root == nil {
		return nil, nil
	}
	type sourceFrame struct {
		node  *sessionproto.LayoutNode
		depth int
	}
	seen := make(map[*sessionproto.LayoutNode]struct{})
	order := make([]*sessionproto.LayoutNode, 0)
	stack := []sourceFrame{{node: root, depth: 1}}
	for len(stack) != 0 {
		last := len(stack) - 1
		frame := stack[last]
		stack = stack[:last]
		node := frame.node
		if node == nil {
			return nil, snapshotProtocolError(errInvalidProtocolSnapshot)
		}
		if frame.depth > maxTreeDepth {
			return nil, snapshotProtocolError(errSnapshotTooDeep)
		}
		if _, exists := seen[node]; exists {
			return nil, snapshotProtocolError(errInvalidProtocolSnapshot)
		}
		seen[node] = struct{}{}
		order = append(order, node)
		switch value := node.Node.(type) {
		case *sessionproto.LayoutNode_Shell:
			if value.Shell == nil {
				return nil, snapshotProtocolError(errInvalidProtocolSnapshot)
			}
		case *sessionproto.LayoutNode_Split:
			if value.Split == nil || value.Split.First == nil || value.Split.Second == nil {
				return nil, snapshotProtocolError(errInvalidProtocolSnapshot)
			}
			stack = append(stack,
				sourceFrame{node: value.Split.Second, depth: frame.depth + 1},
				sourceFrame{node: value.Split.First, depth: frame.depth + 1},
			)
		default:
			return nil, snapshotProtocolError(errInvalidProtocolSnapshot)
		}
	}

	converted := make(map[*sessionproto.LayoutNode]*domain.LayoutNode, len(order))
	for index := len(order) - 1; index >= 0; index-- {
		node := order[index]
		switch value := node.Node.(type) {
		case *sessionproto.LayoutNode_Shell:
			converted[node] = domain.NewShellNode(domain.ObjectID(node.Id), domain.ObjectID(value.Shell.PtyId))
		case *sessionproto.LayoutNode_Split:
			axis, err := axisFromProto(value.Split.Axis)
			if err != nil {
				return nil, err
			}
			if value.Split.RatioTenThousandths > math.MaxUint16 {
				return nil, snapshotProtocolError(errInvalidProtocolSnapshot)
			}
			ratio, err := domain.NewSplitRatio(uint16(value.Split.RatioTenThousandths))
			if err != nil {
				return nil, snapshotProtocolError(err)
			}
			converted[node] = domain.NewSplitNode(
				domain.ObjectID(node.Id),
				axis,
				ratio,
				converted[value.Split.First],
				converted[value.Split.Second],
			)
		}
	}
	return converted[root], nil
}

func axisFromProto(axis sessionproto.PlacementAxis) (domain.Axis, error) {
	switch axis {
	case sessionproto.PlacementAxis_PLACEMENT_AXIS_HORIZONTAL:
		return domain.AxisHorizontal, nil
	case sessionproto.PlacementAxis_PLACEMENT_AXIS_VERTICAL:
		return domain.AxisVertical, nil
	default:
		return 0, snapshotProtocolError(errInvalidProtocolSnapshot)
	}
}

func snapshotFrames(snapshot *domain.Snapshot) ([]*sessionproto.ServerEnvelope, error) {
	wire, err := snapshotToProto(snapshot)
	if err != nil {
		return nil, err
	}
	payload, err := (proto.MarshalOptions{Deterministic: true}).Marshal(wire)
	if err != nil {
		return nil, ports.NewRuntimeError(ports.RuntimeInvariant, err)
	}
	if len(payload) > ports.MaxSnapshotWireBytes {
		return nil, ports.NewRuntimeError(ports.RuntimeOverflow, errSnapshotTooLarge)
	}
	digest := sha256.Sum256(payload)
	begin := &sessionproto.ServerEnvelope{Body: &sessionproto.ServerEnvelope_SnapshotBegin{SnapshotBegin: &sessionproto.SnapshotBegin{
		Revision:   snapshot.Revision(),
		TotalBytes: uint64(len(payload)),
		Sha256:     append([]byte(nil), digest[:]...),
	}}}
	if proto.Size(begin) > ports.MaxFrameBytes {
		return nil, ports.NewRuntimeError(ports.RuntimeOverflow, errSnapshotTooLarge)
	}
	frames := []*sessionproto.ServerEnvelope{begin}
	for offset := 0; offset < len(payload); {
		frameOffset := uint64(offset)
		chunkSize, err := fitSnapshotChunk(payload[offset:], func(data []byte) *sessionproto.ServerEnvelope {
			return snapshotChunkEnvelope(frameOffset, data)
		})
		if err != nil {
			return nil, err
		}
		frames = append(frames, snapshotChunkEnvelope(frameOffset, payload[offset:offset+chunkSize]))
		offset += chunkSize
	}
	end := &sessionproto.ServerEnvelope{Body: &sessionproto.ServerEnvelope_SnapshotEnd{SnapshotEnd: &sessionproto.SnapshotEnd{}}}
	if proto.Size(end) > ports.MaxFrameBytes {
		return nil, ports.NewRuntimeError(ports.RuntimeOverflow, errSnapshotTooLarge)
	}
	return append(frames, end), nil
}

func snapshotChunkEnvelope(offset uint64, data []byte) *sessionproto.ServerEnvelope {
	return &sessionproto.ServerEnvelope{Body: &sessionproto.ServerEnvelope_SnapshotChunk{SnapshotChunk: &sessionproto.SnapshotChunk{
		Offset: offset,
		Data:   data,
	}}}
}

func fitSnapshotChunk(data []byte, build func([]byte) *sessionproto.ServerEnvelope) (int, error) {
	if len(data) == 0 || build == nil || proto.Size(build(data[:1])) > ports.MaxFrameBytes {
		return 0, ports.NewRuntimeError(ports.RuntimeOverflow, errSnapshotTooLarge)
	}
	low, high := 1, len(data)
	for low < high {
		middle := low + (high-low+1)/2
		if proto.Size(build(data[:middle])) <= ports.MaxFrameBytes {
			low = middle
		} else {
			high = middle - 1
		}
	}
	if proto.Size(build(data[:low])) > ports.MaxFrameBytes {
		return 0, ports.NewRuntimeError(ports.RuntimeOverflow, errSnapshotTooLarge)
	}
	return low, nil
}

type snapshotAssembler struct {
	revision uint64
	total    uint64
	digest   [sha256.Size]byte
	data     []byte
	finished bool
}

func newSnapshotAssembler(begin *sessionproto.SnapshotBegin) (*snapshotAssembler, error) {
	if begin == nil || len(begin.Sha256) != sha256.Size {
		return nil, snapshotProtocolError(errInvalidProtocolSnapshot)
	}
	if begin.TotalBytes > ports.MaxSnapshotWireBytes || begin.TotalBytes > uint64(math.MaxInt) {
		return nil, ports.NewRuntimeError(ports.RuntimeOverflow, errSnapshotTooLarge)
	}
	assembler := &snapshotAssembler{
		revision: begin.Revision,
		total:    begin.TotalBytes,
	}
	copy(assembler.digest[:], begin.Sha256)
	return assembler, nil
}

func (a *snapshotAssembler) Add(chunk *sessionproto.SnapshotChunk) error {
	if a == nil {
		return snapshotProtocolError(errSnapshotOrder)
	}
	if a.finished || chunk == nil || len(chunk.Data) == 0 {
		return a.fail(errSnapshotOrder)
	}
	received := uint64(len(a.data))
	if chunk.Offset != received || received > a.total || uint64(len(chunk.Data)) > a.total-received {
		return a.fail(errSnapshotOrder)
	}
	a.data = append(a.data, chunk.Data...)
	return nil
}

func (a *snapshotAssembler) Finish(end *sessionproto.SnapshotEnd) (*domain.Snapshot, error) {
	if a == nil {
		return nil, snapshotProtocolError(errSnapshotOrder)
	}
	if a.finished || end == nil {
		return nil, a.fail(errSnapshotOrder)
	}
	a.finished = true
	defer a.release()
	if uint64(len(a.data)) != a.total {
		return nil, snapshotProtocolError(errSnapshotIncomplete)
	}
	digest := sha256.Sum256(a.data)
	if !bytes.Equal(digest[:], a.digest[:]) {
		return nil, snapshotProtocolError(errSnapshotDigest)
	}
	wire := &sessionproto.Snapshot{}
	if err := (proto.UnmarshalOptions{
		DiscardUnknown: false,
		RecursionLimit: snapshotProtoRecursionLimit,
	}).Unmarshal(a.data, wire); err != nil {
		return nil, snapshotProtocolError(err)
	}
	if wire.Revision != a.revision {
		return nil, snapshotProtocolError(errInvalidProtocolSnapshot)
	}
	return snapshotFromProto(wire)
}

func (a *snapshotAssembler) fail(cause error) error {
	a.finished = true
	a.release()
	return snapshotProtocolError(cause)
}

func (a *snapshotAssembler) release() {
	a.data = nil
}

func snapshotFromFrames(frames []*sessionproto.ServerEnvelope) (*domain.Snapshot, error) {
	if len(frames) == 0 || frames[0] == nil || frames[0].GetSnapshotBegin() == nil {
		return nil, snapshotProtocolError(errSnapshotOrder)
	}
	assembler, err := newSnapshotAssembler(frames[0].GetSnapshotBegin())
	if err != nil {
		return nil, err
	}
	for index := 1; index < len(frames); index++ {
		frame := frames[index]
		if frame == nil {
			return nil, snapshotProtocolError(errSnapshotOrder)
		}
		switch body := frame.Body.(type) {
		case *sessionproto.ServerEnvelope_SnapshotChunk:
			if err := assembler.Add(body.SnapshotChunk); err != nil {
				return nil, err
			}
		case *sessionproto.ServerEnvelope_SnapshotEnd:
			if index != len(frames)-1 {
				return nil, snapshotProtocolError(errSnapshotOrder)
			}
			return assembler.Finish(body.SnapshotEnd)
		default:
			return nil, snapshotProtocolError(errSnapshotOrder)
		}
	}
	return nil, snapshotProtocolError(errSnapshotIncomplete)
}

func snapshotProtocolError(cause error) error {
	return ports.NewRuntimeError(ports.ProtocolViolation, cause)
}
