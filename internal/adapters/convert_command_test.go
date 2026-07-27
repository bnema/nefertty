package adapters

import (
	"reflect"
	"testing"

	"github.com/bnema/nefertty/internal/adapters/sessionproto"
	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
)

func TestConvertCommand(t *testing.T) {
	ratio, err := domain.NewSplitRatio(4321)
	if err != nil {
		t.Fatal(err)
	}
	hint := domain.NewOutputBindingHint(domain.NewOutputFingerprint("ma\xffke", "model", "serial"), "con\xffnector")
	relative, err := domain.NewRelativeDestination(12, domain.PlacementLeft)
	if err != nil {
		t.Fatal(err)
	}
	emptyScreen, err := domain.NewEmptyScreenDestination(13)
	if err != nil {
		t.Fatal(err)
	}
	must := func(command domain.Command, err error) domain.Command {
		if err != nil {
			t.Fatal(err)
		}
		return command
	}

	valid := []struct {
		name    string
		command *sessionproto.ApplyCommand
		want    domain.Command
	}{
		{name: "create monitor", command: applyCommand(&sessionproto.ApplyCommand_CreateMonitor{CreateMonitor: &sessionproto.CreateMonitor{}}), want: domain.NewCreateMonitor()},
		{name: "create screen", command: applyCommand(&sessionproto.ApplyCommand_CreateScreen{CreateScreen: &sessionproto.CreateScreen{MonitorId: 1}}), want: must(domain.NewCreateScreen(1))},
		{name: "activate screen", command: applyCommand(&sessionproto.ApplyCommand_ActivateScreen{ActivateScreen: &sessionproto.ActivateScreen{MonitorId: 1, ScreenId: 2}}), want: must(domain.NewActivateScreen(1, 2))},
		{name: "remove screen", command: applyCommand(&sessionproto.ApplyCommand_RemoveScreen{RemoveScreen: &sessionproto.RemoveScreen{ScreenId: 2}}), want: must(domain.NewRemoveScreen(2))},
		{name: "remove monitor", command: applyCommand(&sessionproto.ApplyCommand_RemoveMonitor{RemoveMonitor: &sessionproto.RemoveMonitor{MonitorId: 1}}), want: must(domain.NewRemoveMonitor(1))},
		{name: "set output binding hint", command: applyCommand(&sessionproto.ApplyCommand_SetOutputBindingHint{SetOutputBindingHint: &sessionproto.SetOutputBindingHint{MonitorId: 1, Hint: &sessionproto.OutputBindingHint{Fingerprint: &sessionproto.OutputFingerprint{Make: []byte("ma\xffke"), Model: []byte("model"), Serial: []byte("serial")}, Connector: []byte("con\xffnector")}}}), want: must(domain.NewSetOutputBindingHint(1, hint))},
		{name: "clear output binding hint", command: applyCommand(&sessionproto.ApplyCommand_SetOutputBindingHint{SetOutputBindingHint: &sessionproto.SetOutputBindingHint{MonitorId: 1}}), want: must(domain.NewSetOutputBindingHint(1, nil))},
		{name: "create leaf", command: applyCommand(&sessionproto.ApplyCommand_CreateLeaf{CreateLeaf: &sessionproto.CreateLeaf{ScreenId: 2}}), want: must(domain.NewCreateLeaf(2))},
		{name: "split leaf", command: applyCommand(&sessionproto.ApplyCommand_SplitLeaf{SplitLeaf: &sessionproto.SplitLeaf{TargetId: 3, Placement: sessionproto.Placement_PLACEMENT_ABOVE}}), want: must(domain.NewSplitLeaf(3, domain.PlacementAbove))},
		{name: "resize split", command: applyCommand(&sessionproto.ApplyCommand_ResizeSplit{ResizeSplit: &sessionproto.ResizeSplit{SplitId: 3, RatioTenThousandths: 4321}}), want: must(domain.NewResizeSplit(3, ratio))},
		{name: "set focused leaf", command: applyCommand(&sessionproto.ApplyCommand_SetFocusedLeaf{SetFocusedLeaf: &sessionproto.SetFocusedLeaf{ScreenId: 2, LeafId: 4}}), want: must(domain.NewSetFocusedLeaf(2, 4))},
		{name: "close leaf", command: applyCommand(&sessionproto.ApplyCommand_CloseLeaf{CloseLeaf: &sessionproto.CloseLeaf{LeafId: 4}}), want: must(domain.NewCloseLeaf(4))},
		{name: "move subtree relative", command: applyCommand(&sessionproto.ApplyCommand_MoveSubtree{MoveSubtree: &sessionproto.MoveSubtree{SourceId: 4, Destination: &sessionproto.MoveSubtree_Relative{Relative: &sessionproto.RelativeDestination{TargetId: 12, Placement: sessionproto.Placement_PLACEMENT_LEFT}}}}), want: must(domain.NewMoveSubtree(4, relative))},
		{name: "move subtree to empty screen", command: applyCommand(&sessionproto.ApplyCommand_MoveSubtree{MoveSubtree: &sessionproto.MoveSubtree{SourceId: 4, Destination: &sessionproto.MoveSubtree_EmptyScreen{EmptyScreen: &sessionproto.EmptyScreenDestination{ScreenId: 13}}}}), want: must(domain.NewMoveSubtree(4, emptyScreen))},
	}
	for _, test := range valid {
		t.Run(test.name, func(t *testing.T) {
			got, err := commandFromProto(test.command)
			if err != nil {
				t.Fatalf("commandFromProto() error = %v", err)
			}
			if got.ExpectedRevision != test.command.ExpectedRevision {
				t.Fatalf("revision = %d, want %d", got.ExpectedRevision, test.command.ExpectedRevision)
			}
			if !reflect.DeepEqual(got.Command, test.want) {
				t.Fatalf("command = %#v, want %#v", got.Command, test.want)
			}
		})
	}

	invalid := []struct {
		name    string
		command *sessionproto.ApplyCommand
	}{
		{name: "nil apply command"},
		{name: "missing command", command: &sessionproto.ApplyCommand{ExpectedRevision: 8}},
		{name: "nil create monitor", command: applyCommand(&sessionproto.ApplyCommand_CreateMonitor{})},
		{name: "create screen zero monitor", command: applyCommand(&sessionproto.ApplyCommand_CreateScreen{CreateScreen: &sessionproto.CreateScreen{}})},
		{name: "activate screen zero screen", command: applyCommand(&sessionproto.ApplyCommand_ActivateScreen{ActivateScreen: &sessionproto.ActivateScreen{MonitorId: 1}})},
		{name: "remove screen zero id", command: applyCommand(&sessionproto.ApplyCommand_RemoveScreen{RemoveScreen: &sessionproto.RemoveScreen{}})},
		{name: "remove monitor zero id", command: applyCommand(&sessionproto.ApplyCommand_RemoveMonitor{RemoveMonitor: &sessionproto.RemoveMonitor{}})},
		{name: "set binding zero monitor", command: applyCommand(&sessionproto.ApplyCommand_SetOutputBindingHint{SetOutputBindingHint: &sessionproto.SetOutputBindingHint{}})},
		{name: "create leaf zero screen", command: applyCommand(&sessionproto.ApplyCommand_CreateLeaf{CreateLeaf: &sessionproto.CreateLeaf{}})},
		{name: "split leaf unknown placement", command: applyCommand(&sessionproto.ApplyCommand_SplitLeaf{SplitLeaf: &sessionproto.SplitLeaf{TargetId: 1, Placement: 99}})},
		{name: "resize split ratio truncation", command: applyCommand(&sessionproto.ApplyCommand_ResizeSplit{ResizeSplit: &sessionproto.ResizeSplit{SplitId: 1, RatioTenThousandths: 1 << 16}})},
		{name: "set focus zero leaf", command: applyCommand(&sessionproto.ApplyCommand_SetFocusedLeaf{SetFocusedLeaf: &sessionproto.SetFocusedLeaf{ScreenId: 1}})},
		{name: "close leaf zero id", command: applyCommand(&sessionproto.ApplyCommand_CloseLeaf{CloseLeaf: &sessionproto.CloseLeaf{}})},
		{name: "move subtree missing destination", command: applyCommand(&sessionproto.ApplyCommand_MoveSubtree{MoveSubtree: &sessionproto.MoveSubtree{SourceId: 1}})},
		{name: "move subtree nil relative", command: applyCommand(&sessionproto.ApplyCommand_MoveSubtree{MoveSubtree: &sessionproto.MoveSubtree{SourceId: 1, Destination: &sessionproto.MoveSubtree_Relative{}}})},
		{name: "move subtree zero empty screen", command: applyCommand(&sessionproto.ApplyCommand_MoveSubtree{MoveSubtree: &sessionproto.MoveSubtree{SourceId: 1, Destination: &sessionproto.MoveSubtree_EmptyScreen{EmptyScreen: &sessionproto.EmptyScreenDestination{}}}})},
	}
	for _, test := range invalid {
		t.Run("reject "+test.name, func(t *testing.T) {
			_, err := commandFromProto(test.command)
			if ports.RuntimeCodeOf(err) != ports.ProtocolViolation {
				t.Fatalf("commandFromProto() code = %v, want %v; error = %v", ports.RuntimeCodeOf(err), ports.ProtocolViolation, err)
			}
		})
	}
}

func applyCommand(command any) *sessionproto.ApplyCommand {
	result := &sessionproto.ApplyCommand{ExpectedRevision: 8}
	switch value := command.(type) {
	case *sessionproto.ApplyCommand_CreateMonitor:
		result.Command = value
	case *sessionproto.ApplyCommand_CreateScreen:
		result.Command = value
	case *sessionproto.ApplyCommand_ActivateScreen:
		result.Command = value
	case *sessionproto.ApplyCommand_RemoveScreen:
		result.Command = value
	case *sessionproto.ApplyCommand_RemoveMonitor:
		result.Command = value
	case *sessionproto.ApplyCommand_SetOutputBindingHint:
		result.Command = value
	case *sessionproto.ApplyCommand_CreateLeaf:
		result.Command = value
	case *sessionproto.ApplyCommand_SplitLeaf:
		result.Command = value
	case *sessionproto.ApplyCommand_ResizeSplit:
		result.Command = value
	case *sessionproto.ApplyCommand_SetFocusedLeaf:
		result.Command = value
	case *sessionproto.ApplyCommand_CloseLeaf:
		result.Command = value
	case *sessionproto.ApplyCommand_MoveSubtree:
		result.Command = value
	default:
		panic("unsupported apply command wrapper")
	}
	return result
}
