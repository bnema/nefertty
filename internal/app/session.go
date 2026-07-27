package app

import (
	"context"
	"os"
	"os/signal"
	"syscall"
)

// RunSession runs the persistent session owner until SIGINT or SIGTERM.
func RunSession(args []string) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return runSession(ctx, args, productionSessionDependencies())
}
