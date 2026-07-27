package app

import (
	"context"
	"os"
	"os/signal"
	"syscall"
)

type compositorRunConfig struct {
	onReady func()
}

// CompositorOption configures compositor process lifecycle notifications.
type CompositorOption func(*compositorRunConfig)

// WithCompositorReady registers a callback invoked after the initial session
// projection, PTY identities, and replay have synchronized.
func WithCompositorReady(callback func()) CompositorOption {
	return func(config *compositorRunConfig) { config.onReady = callback }
}

// RunCompositor maintains the reconnectable in-memory session projection until
// SIGINT or SIGTERM. Rendering and input acquisition belong to later phases.
func RunCompositor(args []string, options ...CompositorOption) error {
	config := compositorRunConfig{}
	for _, option := range options {
		if option != nil {
			option(&config)
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	deps := productionCompositorDependencies()
	deps.onReady = config.onReady
	return runCompositor(ctx, args, deps)
}
