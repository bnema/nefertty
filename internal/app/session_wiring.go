package app

import (
	"context"
	"errors"
	"time"

	"github.com/bnema/nefertty/internal/adapters"
	"github.com/bnema/nefertty/internal/ports"
	"github.com/bnema/nefertty/internal/usecase"
)

var (
	errSessionArguments    = errors.New("nefertty-session does not accept arguments")
	errCompositorArguments = errors.New("nefertty does not accept arguments")
)

type systemClock struct{}

type systemTimer struct{ timer *time.Timer }

func newSystemClock() ports.Clock { return systemClock{} }

func (systemClock) NewTimer(duration time.Duration) ports.Timer {
	return &systemTimer{timer: time.NewTimer(duration)}
}

func (timer *systemTimer) C() <-chan time.Time { return timer.timer.C }
func (timer *systemTimer) Stop() bool          { return timer.timer.Stop() }

type sessionRuntime struct {
	service ports.SessionService
	done    <-chan struct{}
	err     func() error
	close   func(context.Context) error
}

type sessionServer struct {
	serve func(context.Context) error
	stop  func(context.Context) error
	close func() error
}

type sessionDependencies struct {
	clock         ports.Clock
	openStore     func() (ports.SessionStore, error)
	newAuthority  func(ports.SessionStore) (*usecase.SessionAuthority, error)
	newPTYRuntime func() (ports.PTYRuntime, error)
	newRuntime    func(context.Context, *usecase.SessionAuthority, ports.PTYRuntime, ports.Clock) (sessionRuntime, error)
	newServer     func(ports.SessionService, ports.Clock) (sessionServer, error)
}

func productionSessionDependencies() sessionDependencies {
	clock := newSystemClock()
	return sessionDependencies{
		clock:         clock,
		openStore:     adapters.OpenSessionStore,
		newAuthority:  usecase.NewSessionAuthority,
		newPTYRuntime: func() (ports.PTYRuntime, error) { return adapters.NewPTYSupervisor() },
		newRuntime: func(ctx context.Context, authority *usecase.SessionAuthority, pty ports.PTYRuntime, clock ports.Clock) (sessionRuntime, error) {
			runtime, err := usecase.NewSessionRuntime(ctx, authority, pty, clock)
			if err != nil {
				return sessionRuntime{}, err
			}
			return sessionRuntime{
				service: runtime,
				done:    runtime.Done(),
				err:     runtime.Err,
				close:   runtime.Close,
			}, nil
		},
		newServer: func(service ports.SessionService, clock ports.Clock) (sessionServer, error) {
			server, err := adapters.NewProtocolServer(service, clock)
			if err != nil {
				return sessionServer{}, err
			}
			return sessionServer{serve: server.Serve, stop: server.Stop, close: server.Close}, nil
		},
	}
}

func runSession(ctx context.Context, args []string, deps sessionDependencies) error {
	if len(args) != 0 {
		return errSessionArguments
	}
	if ctx == nil {
		ctx = context.Background()
	}

	store, err := deps.openStore()
	if err != nil {
		return err
	}
	// NewSessionAuthority takes ownership of store, including on failure.
	authority, err := deps.newAuthority(store)
	if err != nil {
		return err
	}
	pty, err := deps.newPTYRuntime()
	if err != nil {
		return preservePrimary(err, authority.Close())
	}
	// NewSessionRuntime takes ownership of authority and pty, including on
	// failure, and completes initial reconciliation before returning.
	runtime, err := deps.newRuntime(ctx, authority, pty, deps.clock)
	if err != nil {
		return err
	}
	// NewProtocolServer publishes the socket only after runtime construction and
	// therefore after the first complete reconciliation pass.
	server, err := deps.newServer(runtime.service, deps.clock)
	if err != nil {
		return preservePrimary(err, runtime.close(context.Background()))
	}

	runCtx, cancel := context.WithCancel(ctx)
	serveErr := make(chan error, 1)
	go func() { serveErr <- server.serve(runCtx) }()

	var primary error
	select {
	case primary = <-serveErr:
		if ctx.Err() != nil && errors.Is(primary, ctx.Err()) {
			primary = nil
		}
	case <-runtime.done:
		primary = runtime.err()
	case <-ctx.Done():
		primary = nil
	}
	primary = preservePrimary(primary, server.stop(context.Background()))
	cancel()
	primary = preservePrimary(primary, runtime.close(context.Background()))
	primary = preservePrimary(primary, server.close())
	return primary
}

type compositorClient struct {
	serve func(context.Context) error
	ready <-chan struct{}
	close func() error
}

type compositorDependencies struct {
	clock   ports.Clock
	dial    func(context.Context, ports.Clock) (compositorClient, error)
	onReady func()
}

func productionCompositorDependencies() compositorDependencies {
	return compositorDependencies{
		clock: newSystemClock(),
		dial: func(ctx context.Context, clock ports.Clock) (compositorClient, error) {
			client, err := adapters.DialProtocolClient(ctx, clock)
			if err != nil {
				return compositorClient{}, err
			}
			return compositorClient{serve: client.Serve, ready: client.SyncComplete(), close: client.Close}, nil
		},
	}
}

func runCompositor(ctx context.Context, args []string, deps compositorDependencies) error {
	if len(args) != 0 {
		return errCompositorArguments
	}
	if ctx == nil {
		ctx = context.Background()
	}
	client, err := deps.dial(ctx, deps.clock)
	if err != nil {
		return err
	}
	serveErr := make(chan error, 1)
	go func() { serveErr <- client.serve(ctx) }()
	if client.ready != nil {
		select {
		case <-client.ready:
			if deps.onReady != nil {
				deps.onReady()
			}
		case primary := <-serveErr:
			return preservePrimary(normalizeContextError(ctx, primary), client.close())
		case <-ctx.Done():
			closeErr := client.close()
			return preservePrimary(normalizeContextError(ctx, <-serveErr), closeErr)
		}
	} else if deps.onReady != nil {
		deps.onReady()
	}
	primary := normalizeContextError(ctx, <-serveErr)
	return preservePrimary(primary, client.close())
}

func normalizeContextError(ctx context.Context, err error) error {
	if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		return nil
	}
	return err
}

type lifecycleError struct {
	primary error
	cleanup error
}

func (err *lifecycleError) Error() string   { return err.primary.Error() }
func (err *lifecycleError) Unwrap() []error { return []error{err.primary, err.cleanup} }

func preservePrimary(primary, cleanup error) error {
	if primary == nil {
		return cleanup
	}
	if cleanup == nil {
		return primary
	}
	return &lifecycleError{primary: primary, cleanup: cleanup}
}
