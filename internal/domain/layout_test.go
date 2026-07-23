package domain

import "testing"

func TestAxes(t *testing.T) {
	for _, tt := range []struct{ name string }{{name: "Axes"}} {
		t.Run(tt.name, func(t *testing.T) {

			if AxisHorizontal != Axis(0) || AxisVertical != Axis(1) {
				t.Fatalf("unexpected axes: %v %v", AxisHorizontal, AxisVertical)
			}

		})
	}
}

func TestSplitRatioBounds(t *testing.T) {
	for _, tt := range []struct{ name string }{{name: "SplitRatioBounds"}} {
		t.Run(tt.name, func(t *testing.T) {

			for _, tc := range []struct{ in, want uint16 }{{1, 1}, {9999, 9999}} {
				r, err := NewSplitRatio(tc.in)
				if err != nil || r.TenThousandths() != tc.want {
					t.Fatalf("%d: %v %v", tc.in, r, err)
				}
			}
			for _, in := range []uint16{0, 10000, 65535} {
				if _, err := NewSplitRatio(in); err != ErrInvalidSplitRatio {
					t.Fatalf("%d: got %v", in, err)
				}
			}

		})
	}
}
