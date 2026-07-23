package app

import "testing"

func TestRun(t *testing.T) {
	tests := []struct {
		name string
		run  func([]string) error
	}{
		{name: "compositor", run: RunCompositor},
		{name: "session", run: RunSession},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.run([]string{"--test"}); err != nil {
				t.Fatalf("run() error = %v", err)
			}
		})
	}
}
