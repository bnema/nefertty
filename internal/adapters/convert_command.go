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
		if value.CreateMonitor == nil {
			return domain.VersionedCommand{}, protocolConversionError(errInvalidProtocolCommand)
		}
		command = domain.NewCreateMonitor()
	case *sessionproto.ApplyCommand_CreateScreen:
		if value.CreateScreen == nil {
			return domain.VersionedCommand{}, protocolConversionError(errInvalidProtocolCommand)
		}
		command, err = domain.NewCreateScreen(domain.ObjectID(value.CreateScreen.MonitorId))
	case *sessionproto.ApplyCommand_ActivateScreen:
		if value.ActivateScreen == nil {
			return domain.VersionedCommand{}, protocolConversionError(errInvalidProtocolCommand)
		}
		command, err = domain.NewActivateScreen(
			domain.ObjectID(value.ActivateScreen.MonitorId),
			domain.ObjectID(value.ActivateScreen.ScreenId),
		)
	case *sessionproto.ApplyCommand_RemoveScreen:
		if value.RemoveScreen == nil {
			return domain.VersionedCommand{}, protocolConversionError(errInvalidProtocolCommand)
		}
		command, err = domain.NewRemoveScreen(domain.ObjectID(value.RemoveScreen.ScreenId))
	case *sessionproto.ApplyCommand_RemoveMonitor:
		if value.RemoveMonitor == nil {
			return domain.VersionedCommand{}, protocolConversionError(errInvalidProtocolCommand)
		}
		command, err = domain.NewRemoveMonitor(domain.ObjectID(value.RemoveMonitor.MonitorId))
	case *sessionproto.ApplyCommand_SetOutputBindingHint:
		if value.SetOutputBindingHint == nil {
			return domain.VersionedCommand{}, protocolConversionError(errInvalidProtocolCommand)
		}
		command, err = domain.NewSetOutputBindingHint(
			domain.ObjectID(value.SetOutputBindingHint.MonitorId),
			bindingHintFromProto(value.SetOutputBindingHint.Hint),
		)
	case *sessionproto.ApplyCommand_CreateLeaf:
		if value.CreateLeaf == nil {
			return domain.VersionedCommand{}, protocolConversionError(errInvalidProtocolCommand)
		}
		command, err = domain.NewCreateLeaf(domain.ObjectID(value.CreateLeaf.ScreenId))
	case *sessionproto.ApplyCommand_SplitLeaf:
		if value.SplitLeaf == nil {
			return domain.VersionedCommand{}, protocolConversionError(errInvalidProtocolCommand)
		}
		placement, placementErr := placementFromProto(value.SplitLeaf.Placement)
		if placementErr != nil {
			return domain.VersionedCommand{}, placementErr
		}
		command, err = domain.NewSplitLeaf(domain.ObjectID(value.SplitLeaf.TargetId), placement)
	case *sessionproto.ApplyCommand_ResizeSplit:
		if value.ResizeSplit == nil || value.ResizeSplit.RatioTenThousandths > math.MaxUint16 {
			return domain.VersionedCommand{}, protocolConversionError(errInvalidProtocolCommand)
		}
		var ratio domain.SplitRatio
		ratio, err = domain.NewSplitRatio(uint16(value.ResizeSplit.RatioTenThousandths))
		if err == nil {
			command, err = domain.NewResizeSplit(domain.ObjectID(value.ResizeSplit.SplitId), ratio)
		}
	case *sessionproto.ApplyCommand_SetFocusedLeaf:
		if value.SetFocusedLeaf == nil {
			return domain.VersionedCommand{}, protocolConversionError(errInvalidProtocolCommand)
		}
		command, err = domain.NewSetFocusedLeaf(
			domain.ObjectID(value.SetFocusedLeaf.ScreenId),
			domain.ObjectID(value.SetFocusedLeaf.LeafId),
		)
	case *sessionproto.ApplyCommand_CloseLeaf:
		if value.CloseLeaf == nil {
			return domain.VersionedCommand{}, protocolConversionError(errInvalidProtocolCommand)
		}
		command, err = domain.NewCloseLeaf(domain.ObjectID(value.CloseLeaf.LeafId))
	case *sessionproto.ApplyCommand_MoveSubtree:
		if value.MoveSubtree == nil {
			return domain.VersionedCommand{}, protocolConversionError(errInvalidProtocolCommand)
		}
		var destination domain.MoveDestination
		destination, err = moveDestinationFromProto(value.MoveSubtree)
		if err == nil {
			command, err = domain.NewMoveSubtree(domain.ObjectID(value.MoveSubtree.SourceId), destination)
		}
	default:
		return domain.VersionedCommand{}, protocolConversionError(errInvalidProtocolCommand)
	}
	if err != nil {
		return domain.VersionedCommand{}, protocolConversionError(err)
	}
	return domain.VersionedCommand{ExpectedRevision: apply.ExpectedRevision, Command: command}, nil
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
