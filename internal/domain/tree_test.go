package domain_test

import (
	"testing"

	"github.com/bnema/nefertty/internal/domain"
)

func TestCanonicalTreeConstruction(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{
			name: "CanonicalTreeConstruction",
			check: func(t *testing.T) {
				ratio, err := domain.NewSplitRatio(5000)
				if err != nil {
					t.Fatalf("NewSplitRatio(5000): %v", err)
				}

				first := domain.NewShellNode(5, 50)
				second := domain.NewShellNode(6, 60)
				root := domain.NewSplitNode(4, domain.AxisHorizontal, ratio, first, second)
				screen := domain.NewScreen(2, root, 6)
				empty := domain.NewScreen(3, nil, 0)
				fingerprint := domain.NewOutputFingerprint("Acme", "Panel", "S1")
				hint := domain.NewOutputBindingHint(fingerprint, "DP-1")
				monitor := domain.NewMonitor(1, []domain.Screen{screen, empty}, 2, hint)

				if got := monitor.ID(); got != 1 {
					t.Errorf("monitor ID = %d, want 1", got)
				}
				if got := monitor.ActiveScreen(); got != 2 {
					t.Errorf("active screen = %d, want 2", got)
				}

				screens := monitor.Screens()
				if len(screens) != 2 || screens[0].ID() != 2 || screens[1].ID() != 3 {
					t.Fatalf("screens = %#v, want IDs [2 3]", screens)
				}
				if screens[0].Focus() != 6 {
					t.Errorf("focus = %d, want 6", screens[0].Focus())
				}
				if screens[0].Root() != root {
					t.Error("screen root differs from constructed root")
				}
				if screens[1].Root() != nil || screens[1].Focus() != 0 {
					t.Errorf("empty screen root/focus = %v/%d, want nil/0", screens[1].Root(), screens[1].Focus())
				}

				if root.ID() != 4 || root.IsShell() {
					t.Errorf("root ID/isShell = %d/%t, want 4/false", root.ID(), root.IsShell())
				}
				if root.Axis() != domain.AxisHorizontal || root.Ratio().TenThousandths() != 5000 {
					t.Errorf("root axis/ratio = %d/%d, want horizontal/5000", root.Axis(), root.Ratio().TenThousandths())
				}
				gotFirst, gotSecond := root.Children()
				if gotFirst != first || gotSecond != second {
					t.Error("split children do not preserve first, second order")
				}
				if !gotFirst.IsShell() || gotFirst.ID() != 5 || gotFirst.PTY() != 50 {
					t.Errorf("first shell = ID %d, shell %t, PTY %d", gotFirst.ID(), gotFirst.IsShell(), gotFirst.PTY())
				}
				if !gotSecond.IsShell() || gotSecond.ID() != 6 || gotSecond.PTY() != 60 {
					t.Errorf("second shell = ID %d, shell %t, PTY %d", gotSecond.ID(), gotSecond.IsShell(), gotSecond.PTY())
				}

				gotHint := monitor.OutputBindingHint()
				if gotHint == nil || gotHint == hint {
					t.Fatal("monitor hint must be a non-nil value copy")
				}
				if gotHint.Connector() != "DP-1" {
					t.Errorf("connector = %q, want DP-1", gotHint.Connector())
				}
				gotFingerprint := gotHint.Fingerprint()
				if gotFingerprint == nil || gotFingerprint == fingerprint {
					t.Fatal("fingerprint must be a non-nil value copy")
				}
				if gotFingerprint.Make() != "Acme" || gotFingerprint.Model() != "Panel" || gotFingerprint.Serial() != "S1" {
					t.Errorf("fingerprint = %q/%q/%q, want Acme/Panel/S1", gotFingerprint.Make(), gotFingerprint.Model(), gotFingerprint.Serial())
				}
				if again := gotHint.Fingerprint(); again == gotFingerprint {
					t.Error("Fingerprint returned the same pointer twice")
				}
				if again := monitor.OutputBindingHint(); again == gotHint {
					t.Error("OutputBindingHint returned the same pointer twice")
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}

func TestMonitorScreensAreCopied(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{
			name: "MonitorScreensAreCopied",
			check: func(t *testing.T) {
				original := []domain.Screen{
					domain.NewScreen(2, nil, 0),
					domain.NewScreen(3, nil, 0),
				}
				monitor := domain.NewMonitor(1, original, 2, nil)

				original[0] = domain.NewScreen(9, nil, 0)
				if got := monitor.Screens()[0].ID(); got != 2 {
					t.Fatalf("screen after input mutation = %d, want 2", got)
				}

				returned := monitor.Screens()
				returned[0] = domain.NewScreen(10, nil, 0)
				if got := monitor.Screens()[0].ID(); got != 2 {
					t.Fatalf("screen after returned-slice mutation = %d, want 2", got)
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}

func TestOutputBindingHintAllowsNoFingerprint(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{
			name: "OutputBindingHintAllowsNoFingerprint",
			check: func(t *testing.T) {
				hint := domain.NewOutputBindingHint(nil, "DP-1")
				if got := hint.Fingerprint(); got != nil {
					t.Errorf("fingerprint = %#v, want nil", got)
				}
				if got := hint.Connector(); got != "DP-1" {
					t.Errorf("connector = %q, want DP-1", got)
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}

func TestCanonicalSnapshotQueries(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{
			name: "CanonicalSnapshotQueries",
			check: func(t *testing.T) {
				ratio, err := domain.NewSplitRatio(5000)
				if err != nil {
					t.Fatal(err)
				}
				first := domain.NewShellNode(5, 50)
				second := domain.NewShellNode(6, 60)
				root := domain.NewSplitNode(4, domain.AxisHorizontal, ratio, first, second)
				monitor := domain.NewMonitor(1, []domain.Screen{
					domain.NewScreen(2, root, 6),
					domain.NewScreen(3, nil, 0),
				}, 2, nil)
				snapshot, err := domain.NewSnapshot(7, []domain.Monitor{monitor})
				if err != nil {
					t.Fatalf("NewSnapshot: %v", err)
				}
				if got := snapshot.Revision(); got != 7 {
					t.Errorf("Revision() = %d, want 7", got)
				}
				monitors := snapshot.Monitors()
				monitors[0] = domain.NewMonitor(99, nil, 0, nil)
				if got := snapshot.Monitors()[0].ID(); got != 1 {
					t.Errorf("Monitors slice aliases snapshot: %d", got)
				}
				if got, ok := snapshot.FindNode(6); !ok || got.ID() != 6 {
					t.Errorf("FindNode(6) = %v, %t", got, ok)
				}
				if got, ok := snapshot.FindNode(99); ok || got != nil {
					t.Errorf("FindNode(99) = %v, %t", got, ok)
				}
				if got, ok := snapshot.FindNode(1); ok || got != nil {
					t.Errorf("FindNode monitor ID = %v, %t", got, ok)
				}
				if got, ok := snapshot.FindNode(2); ok || got != nil {
					t.Errorf("FindNode screen ID = %v, %t", got, ok)
				}
				if got, ok := snapshot.FindParent(6); !ok || got.ID() != 4 {
					t.Errorf("FindParent(6) = %v, %t", got, ok)
				}
				if got, ok := snapshot.FindParent(4); ok || got != nil {
					t.Errorf("FindParent(root) = %v, %t", got, ok)
				}
				leaves := snapshot.LeavesDepthFirst()
				if len(leaves) != 2 || leaves[0].ID() != 5 || leaves[1].ID() != 6 {
					t.Errorf("LeavesDepthFirst() = %#v, want [5 6]", leaves)
				}
				if again := snapshot.LeavesDepthFirst(); len(again) != 2 || again[0].ID() != 5 || again[1].ID() != 6 {
					t.Errorf("queries mutated snapshot: %#v", again)
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}
