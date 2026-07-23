package domain

import "testing"

func TestAxes(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{
			name: "Axes",
			check: func(t *testing.T) {
				if AxisHorizontal != Axis(0) || AxisVertical != Axis(1) {
					t.Fatalf("unexpected axes: %v %v", AxisHorizontal, AxisVertical)
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.check)
	}
}

func TestSplitRatioBounds(t *testing.T) {
	tests := []struct {
		name    string
		input   uint16
		want    uint16
		wantErr error
	}{
		{name: "minimum", input: 1, want: 1},
		{name: "maximum", input: 9999, want: 9999},
		{name: "zero", input: 0, wantErr: ErrInvalidSplitRatio},
		{name: "ten thousand", input: 10000, wantErr: ErrInvalidSplitRatio},
		{name: "uint16 maximum", input: 65535, wantErr: ErrInvalidSplitRatio},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ratio, err := NewSplitRatio(tt.input)
			if err != tt.wantErr {
				t.Fatalf("NewSplitRatio(%d) error = %v, want %v", tt.input, err, tt.wantErr)
			}
			if err == nil && ratio.TenThousandths() != tt.want {
				t.Fatalf("NewSplitRatio(%d).TenThousandths() = %d, want %d", tt.input, ratio.TenThousandths(), tt.want)
			}
		})
	}
}
