package session_test

import (
	"testing"

	"github.com/bnema/nefertty/internal/session"
)

func TestCanonicalTreeConstruction(t *testing.T) {
	ratio, err := session.NewSplitRatio(5000)
	if err != nil {
		t.Fatalf("NewSplitRatio(5000): %v", err)
	}

	first := session.NewShellNode(5, 50)
	second := session.NewShellNode(6, 60)
	root := session.NewSplitNode(4, session.AxisHorizontal, ratio, first, second)
	screen := session.NewScreen(2, root, 6)
	empty := session.NewScreen(3, nil, 0)
	fingerprint := session.NewOutputFingerprint("Acme", "Panel", "S1")
	hint := session.NewOutputBindingHint(fingerprint, "DP-1")
	monitor := session.NewMonitor(1, []session.Screen{screen, empty}, 2, hint)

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
	if root.Axis() != session.AxisHorizontal || root.Ratio().TenThousandths() != 5000 {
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
}

func TestMonitorScreensAreCopied(t *testing.T) {
	original := []session.Screen{
		session.NewScreen(2, nil, 0),
		session.NewScreen(3, nil, 0),
	}
	monitor := session.NewMonitor(1, original, 2, nil)

	original[0] = session.NewScreen(9, nil, 0)
	if got := monitor.Screens()[0].ID(); got != 2 {
		t.Fatalf("screen after input mutation = %d, want 2", got)
	}

	returned := monitor.Screens()
	returned[0] = session.NewScreen(10, nil, 0)
	if got := monitor.Screens()[0].ID(); got != 2 {
		t.Fatalf("screen after returned-slice mutation = %d, want 2", got)
	}
}

func TestOutputBindingHintAllowsNoFingerprint(t *testing.T) {
	hint := session.NewOutputBindingHint(nil, "DP-1")
	if got := hint.Fingerprint(); got != nil {
		t.Errorf("fingerprint = %#v, want nil", got)
	}
	if got := hint.Connector(); got != "DP-1" {
		t.Errorf("connector = %q, want DP-1", got)
	}
}
