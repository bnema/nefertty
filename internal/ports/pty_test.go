package ports

import "testing"

func TestPTYSize(t *testing.T) {
	tests := []struct {
		name       string
		rows, cols uint32
		valid      bool
	}{
		{name: "minimum valid", rows: 1, cols: 1, valid: true},
		{name: "maximum valid", rows: 1<<16 - 1, cols: 1<<16 - 1, valid: true},
		{name: "zero rows", rows: 0, cols: 80, valid: false},
		{name: "zero columns", rows: 24, cols: 0, valid: false},
		{name: "row overflow", rows: 1 << 16, cols: 80, valid: false},
		{name: "column overflow", rows: 24, cols: 1 << 16, valid: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := NewPTYSize(test.rows, test.cols)
			if (err == nil) != test.valid {
				t.Fatalf("NewPTYSize() error = %v, want valid %t", err, test.valid)
			}
			if err == nil && !got.Valid() {
				t.Fatal("valid constructed size is not valid")
			}
		})
	}
}
