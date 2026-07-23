package app

import "testing"

func TestRun(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func([]string) error
	}{
		{name: "compositor", run: RunCompositor},
		{name: "session", run: RunSession},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.run([]string{"--test"}); err != nil {
				t.Fatalf("run() error = %v", err)
			}
		})
	}
}
