package app

import (
	"context"
	"os"
	"os/signal"
	"syscall"
)

// RunCompositor maintains the reconnectable in-memory session projection until
// SIGINT or SIGTERM. Rendering and input acquisition belong to later phases.
func RunCompositor(args []string) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return runCompositor(ctx, args, productionCompositorDependencies())
}
