package adapters

import (
	"errors"
	"math"

	"github.com/bnema/nefertty/internal/adapters/sessionproto"
	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
)

var errInvalidProtocolCommand = errors.New("invalid protocol command")

func commandFromProto(apply *sessionproto.ApplyCommand) (domain.VersionedCommand, error) {
	if apply == nil {
		return domain.VersionedCommand{}, protocolConversionError(errInvalidProtocolCommand)
	}
	var command domain.Command
	var err error
	switch value := apply.Command.(type) {
	case *sessionproto.ApplyCommand_CreateMonitor:
		command, err = createMonitorFromProto(value.CreateMonitor)
	case *sessionproto.ApplyCommand_CreateScreen:
		command, err = createScreenFromProto(value.CreateScreen)
	case *sessionproto.ApplyCommand_ActivateScreen:
		command, err = activateScreenFromProto(value.ActivateScreen)
	case *sessionproto.ApplyCommand_RemoveScreen:
		command, err = removeScreenFromProto(value.RemoveScreen)
	case *sessionproto.ApplyCommand_RemoveMonitor:
		command, err = removeMonitorFromProto(value.RemoveMonitor)
	case *sessionproto.ApplyCommand_SetOutputBindingHint:
		command, err = setOutputBindingHintFromProto(value.SetOutputBindingHint)
	case *sessionproto.ApplyCommand_CreateLeaf:
		command, err = createLeafFromProto(value.CreateLeaf)
	case *sessionproto.ApplyCommand_SplitLeaf:
		command, err = splitLeafFromProto(value.SplitLeaf)
	case *sessionproto.ApplyCommand_ResizeSplit:
		command, err = resizeSplitFromProto(value.ResizeSplit)
	case *sessionproto.ApplyCommand_SetFocusedLeaf:
		command, err = setFocusedLeafFromProto(value.SetFocusedLeaf)
	case *sessionproto.ApplyCommand_CloseLeaf:
		command, err = closeLeafFromProto(value.CloseLeaf)
	case *sessionproto.ApplyCommand_MoveSubtree:
		command, err = moveSubtreeFromProto(value.MoveSubtree)
	default:
		err = errInvalidProtocolCommand
	}
	if err != nil {
		return domain.VersionedCommand{}, protocolConversionError(err)
	}
	return domain.VersionedCommand{ExpectedRevision: apply.ExpectedRevision, Command: command}, nil
}

func createMonitorFromProto(value *sessionproto.CreateMonitor) (domain.Command, error) {
	if value == nil {
		return nil, errInvalidProtocolCommand
	}
	return domain.NewCreateMonitor(), nil
}

func createScreenFromProto(value *sessionproto.CreateScreen) (domain.Command, error) {
	if value == nil {
		return nil, errInvalidProtocolCommand
	}
	return domain.NewCreateScreen(domain.ObjectID(value.MonitorId))
}

func activateScreenFromProto(value *sessionproto.ActivateScreen) (domain.Command, error) {
	if value == nil {
		return nil, errInvalidProtocolCommand
	}
	return domain.NewActivateScreen(domain.ObjectID(value.MonitorId), domain.ObjectID(value.ScreenId))
}

func removeScreenFromProto(value *sessionproto.RemoveScreen) (domain.Command, error) {
	if value == nil {
		return nil, errInvalidProtocolCommand
	}
	return domain.NewRemoveScreen(domain.ObjectID(value.ScreenId))
}

func removeMonitorFromProto(value *sessionproto.RemoveMonitor) (domain.Command, error) {
	if value == nil {
		return nil, errInvalidProtocolCommand
	}
	return domain.NewRemoveMonitor(domain.ObjectID(value.MonitorId))
}

func setOutputBindingHintFromProto(value *sessionproto.SetOutputBindingHint) (domain.Command, error) {
	if value == nil {
		return nil, errInvalidProtocolCommand
	}
	return domain.NewSetOutputBindingHint(domain.ObjectID(value.MonitorId), bindingHintFromProto(value.Hint))
}

func createLeafFromProto(value *sessionproto.CreateLeaf) (domain.Command, error) {
	if value == nil {
		return nil, errInvalidProtocolCommand
	}
	return domain.NewCreateLeaf(domain.ObjectID(value.ScreenId))
}

func splitLeafFromProto(value *sessionproto.SplitLeaf) (domain.Command, error) {
	if value == nil {
		return nil, errInvalidProtocolCommand
	}
	placement, err := placementFromProto(value.Placement)
	if err != nil {
		return nil, err
	}
	return domain.NewSplitLeaf(domain.ObjectID(value.TargetId), placement)
}

func resizeSplitFromProto(value *sessionproto.ResizeSplit) (domain.Command, error) {
	if value == nil || value.RatioTenThousandths > math.MaxUint16 {
		return nil, errInvalidProtocolCommand
	}
	ratio, err := domain.NewSplitRatio(uint16(value.RatioTenThousandths))
	if err != nil {
		return nil, err
	}
	return domain.NewResizeSplit(domain.ObjectID(value.SplitId), ratio)
}

func setFocusedLeafFromProto(value *sessionproto.SetFocusedLeaf) (domain.Command, error) {
	if value == nil {
		return nil, errInvalidProtocolCommand
	}
	return domain.NewSetFocusedLeaf(domain.ObjectID(value.ScreenId), domain.ObjectID(value.LeafId))
}

func closeLeafFromProto(value *sessionproto.CloseLeaf) (domain.Command, error) {
	if value == nil {
		return nil, errInvalidProtocolCommand
	}
	return domain.NewCloseLeaf(domain.ObjectID(value.LeafId))
}

func moveSubtreeFromProto(value *sessionproto.MoveSubtree) (domain.Command, error) {
	if value == nil {
		return nil, errInvalidProtocolCommand
	}
	destination, err := moveDestinationFromProto(value)
	if err != nil {
		return nil, err
	}
	return domain.NewMoveSubtree(domain.ObjectID(value.SourceId), destination)
}

func bindingHintFromProto(hint *sessionproto.OutputBindingHint) *domain.OutputBindingHint {
	if hint == nil {
		return nil
	}
	var fingerprint *domain.OutputFingerprint
	if hint.Fingerprint != nil {
		fingerprint = domain.NewOutputFingerprint(
			string(hint.Fingerprint.Make),
			string(hint.Fingerprint.Model),
			string(hint.Fingerprint.Serial),
		)
	}
	return domain.NewOutputBindingHint(fingerprint, string(hint.Connector))
}

func placementFromProto(placement sessionproto.Placement) (domain.Placement, error) {
	switch placement {
	case sessionproto.Placement_PLACEMENT_LEFT:
		return domain.PlacementLeft, nil
	case sessionproto.Placement_PLACEMENT_RIGHT:
		return domain.PlacementRight, nil
	case sessionproto.Placement_PLACEMENT_ABOVE:
		return domain.PlacementAbove, nil
	case sessionproto.Placement_PLACEMENT_BELOW:
		return domain.PlacementBelow, nil
	default:
		return 0, protocolConversionError(errInvalidProtocolCommand)
	}
}

func moveDestinationFromProto(move *sessionproto.MoveSubtree) (domain.MoveDestination, error) {
	switch destination := move.Destination.(type) {
	case *sessionproto.MoveSubtree_Relative:
		if destination.Relative == nil {
			return nil, protocolConversionError(errInvalidProtocolCommand)
		}
		placement, err := placementFromProto(destination.Relative.Placement)
		if err != nil {
			return nil, err
		}
		result, err := domain.NewRelativeDestination(domain.ObjectID(destination.Relative.TargetId), placement)
		if err != nil {
			return nil, protocolConversionError(err)
		}
		return result, nil
	case *sessionproto.MoveSubtree_EmptyScreen:
		if destination.EmptyScreen == nil {
			return nil, protocolConversionError(errInvalidProtocolCommand)
		}
		result, err := domain.NewEmptyScreenDestination(domain.ObjectID(destination.EmptyScreen.ScreenId))
		if err != nil {
			return nil, protocolConversionError(err)
		}
		return result, nil
	default:
		return nil, protocolConversionError(errInvalidProtocolCommand)
	}
}

func protocolConversionError(cause error) error {
	return ports.NewRuntimeError(ports.ProtocolViolation, cause)
}
