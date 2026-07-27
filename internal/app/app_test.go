package app

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
	portsmocks "github.com/bnema/nefertty/internal/ports/mocks"
	"github.com/bnema/nefertty/internal/usecase"
	"github.com/stretchr/testify/mock"
)

func TestRunSessionConstructionFailures(t *testing.T) {
	tests := []struct {
		name       string
		arrange    func(*testing.T, *[]string) sessionDependencies
		wantEvents []string
		wantErr    error
	}{
		{
			name: "store",
			arrange: func(t *testing.T, events *[]string) sessionDependencies {
				primary := errors.New("open store")
				deps := inertSessionDependencies(t, events)
				deps.openStore = func() (ports.SessionStore, error) {
					*events = append(*events, "store.open")
					return nil, primary
				}
				return deps
			},
			wantEvents: []string{"store.open"},
			wantErr:    errors.New("open store"),
		},
		{
			name: "authority",
			arrange: func(t *testing.T, events *[]string) sessionDependencies {
				primary := errors.New("new authority")
				store := portsmocks.NewMockSessionStore(t)
				store.EXPECT().Load().Return(ports.PersistedState{}, primary).Once()
				store.EXPECT().Close().Run(func() { *events = append(*events, "store.close") }).Return(nil).Once()
				deps := inertSessionDependencies(t, events)
				deps.openStore = func() (ports.SessionStore, error) {
					*events = append(*events, "store.open")
					return store, nil
				}
				deps.newAuthority = func(store ports.SessionStore) (*usecase.SessionAuthority, error) {
					*events = append(*events, "authority.new")
					return usecase.NewSessionAuthority(store)
				}
				return deps
			},
			wantEvents: []string{"store.open", "authority.new", "store.close"},
			wantErr:    errors.New("new authority"),
		},
		{
			name: "pty supervisor",
			arrange: func(t *testing.T, events *[]string) sessionDependencies {
				primary := errors.New("new pty")
				deps := inertSessionDependencies(t, events)
				deps.newPTYRuntime = func() (ports.PTYRuntime, error) {
					*events = append(*events, "pty.new")
					return nil, primary
				}
				return deps
			},
			wantEvents: []string{"store.open", "authority.new", "pty.new", "authority.close"},
			wantErr:    errors.New("new pty"),
		},
		{
			name: "session runtime",
			arrange: func(t *testing.T, events *[]string) sessionDependencies {
				deps := inertSessionDependencies(t, events)
				deps.newRuntime = func(_ context.Context, authority *usecase.SessionAuthority, pty ports.PTYRuntime, clock ports.Clock) (sessionRuntime, error) {
					*events = append(*events, "runtime.new")
					canceled, cancel := context.WithCancel(context.Background())
					cancel()
					_, err := usecase.NewSessionRuntime(canceled, authority, pty, clock)
					return sessionRuntime{}, err
				}
				return deps
			},
			wantEvents: []string{"store.open", "authority.new", "pty.new", "runtime.new", "pty.close", "authority.close"},
			wantErr:    context.Canceled,
		},
		{
			name: "protocol server",
			arrange: func(t *testing.T, events *[]string) sessionDependencies {
				primary := errors.New("new server")
				deps := inertSessionDependencies(t, events)
				deps.newServer = func(ports.SessionService, ports.Clock) (sessionServer, error) {
					*events = append(*events, "server.new")
					return sessionServer{}, primary
				}
				return deps
			},
			wantEvents: []string{"store.open", "authority.new", "pty.new", "runtime.new", "server.new", "runtime.close"},
			wantErr:    errors.New("new server"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var events []string
			deps := tt.arrange(t, &events)

			err := runSession(context.Background(), nil, deps)

			if err == nil || err.Error() != tt.wantErr.Error() {
				t.Fatalf("runSession() error = %v, want primary %v", err, tt.wantErr)
			}
			if !reflect.DeepEqual(events, tt.wantEvents) {
				t.Fatalf("events = %#v, want %#v", events, tt.wantEvents)
			}
		})
	}
}

func TestRunSessionShutdown(t *testing.T) {
	serveErr := errors.New("serve")
	runtimeErr := errors.New("runtime")
	stopErr := errors.New("stop")
	runtimeCloseErr := errors.New("runtime close")
	serverCloseErr := errors.New("server close")
	tests := []struct {
		name        string
		ctx         func() context.Context
		runtimeErr  error
		serveErr    error
		cleanupErrs []error
		wantPrimary error
	}{
		{
			name: "signal cancellation is clean",
			ctx: func() context.Context {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx
			},
		},
		{
			name:        "serve error remains primary",
			ctx:         context.Background,
			serveErr:    serveErr,
			cleanupErrs: []error{stopErr, runtimeCloseErr, serverCloseErr},
			wantPrimary: serveErr,
		},
		{
			name:        "runtime fatal remains primary",
			ctx:         context.Background,
			runtimeErr:  runtimeErr,
			cleanupErrs: []error{stopErr, runtimeCloseErr, serverCloseErr},
			wantPrimary: runtimeErr,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var eventsMu sync.Mutex
			var events []string
			record := func(event string) {
				eventsMu.Lock()
				events = append(events, event)
				eventsMu.Unlock()
			}
			deps := inertSessionDependencies(t, &events)
			runtimeDone := make(chan struct{})
			if tt.runtimeErr != nil {
				close(runtimeDone)
			}
			deps.newRuntime = func(context.Context, *usecase.SessionAuthority, ports.PTYRuntime, ports.Clock) (sessionRuntime, error) {
				record("runtime.new")
				return sessionRuntime{
					service: portsmocks.NewMockSessionService(t),
					done:    runtimeDone,
					err:     func() error { return tt.runtimeErr },
					close: func(context.Context) error {
						record("runtime.close")
						if len(tt.cleanupErrs) > 1 {
							return tt.cleanupErrs[1]
						}
						return nil
					},
				}, nil
			}
			serveStarted := make(chan struct{})
			serveDone := make(chan struct{})
			stopRequested := make(chan struct{})
			deps.newServer = func(ports.SessionService, ports.Clock) (sessionServer, error) {
				record("server.new")
				return sessionServer{
					serve: func(ctx context.Context) error {
						record("server.serve")
						close(serveStarted)
						defer close(serveDone)
						if tt.serveErr != nil {
							return tt.serveErr
						}
						select {
						case <-stopRequested:
							return nil
						case <-ctx.Done():
							return ctx.Err()
						}
					},
					stop: func(context.Context) error {
						<-serveStarted
						record("server.stop")
						close(stopRequested)
						<-serveDone
						if len(tt.cleanupErrs) > 0 {
							return tt.cleanupErrs[0]
						}
						return nil
					},
					close: func() error {
						record("server.close")
						if len(tt.cleanupErrs) > 2 {
							return tt.cleanupErrs[2]
						}
						return nil
					},
				}, nil
			}

			err := runSession(tt.ctx(), nil, deps)

			wantEvents := []string{"store.open", "authority.new", "pty.new", "runtime.new", "server.new", "server.serve", "server.stop", "runtime.close", "server.close"}
			eventsMu.Lock()
			gotEvents := append([]string(nil), events...)
			eventsMu.Unlock()
			if !reflect.DeepEqual(gotEvents, wantEvents) {
				t.Fatalf("events = %#v, want %#v", gotEvents, wantEvents)
			}
			if tt.wantPrimary == nil {
				if err != nil {
					t.Fatalf("runSession() error = %v", err)
				}
				return
			}
			if err == nil || err.Error() != tt.wantPrimary.Error() || !errors.Is(err, tt.wantPrimary) {
				t.Fatalf("runSession() error = %v, want primary %v", err, tt.wantPrimary)
			}
			for _, cleanupErr := range tt.cleanupErrs {
				if !errors.Is(err, cleanupErr) {
					t.Errorf("runSession() error %v does not retain cleanup error %v", err, cleanupErr)
				}
			}
		})
	}
}

func TestRunSessionRealRuntimeFatalOrdering(t *testing.T) {
	tests := []struct {
		name  string
		check func(*testing.T)
	}{
		{name: "server stops before runtime-owned resources close", check: func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			events := &testEventLog{}
			initial := ports.PersistedState{Snapshot: mustEmptySnapshot(t), AllocatorNext: 1}
			store := portsmocks.NewMockSessionStore(t)
			store.EXPECT().Load().Return(initial, nil).Once()
			startupHead := make(chan struct{})
			store.EXPECT().Head().Run(func() { close(startupHead) }).Return(nil, false, nil).Once()
			storeCloseErr := errors.New("store close")
			storeClosed := make(chan struct{})
			store.EXPECT().Close().Run(func() {
				events.add("authority.close")
				close(storeClosed)
			}).Return(storeCloseErr).Once()

			serveReady := make(chan struct{})
			primary := ports.NewRuntimeError(ports.RuntimeOverflow, errors.New("fatal PTY event"))
			pty := portsmocks.NewMockPTYRuntime(t)
			pty.EXPECT().NextEvent(mock.Anything).RunAndReturn(func(context.Context) (ports.PTYEvent, error) {
				for _, ready := range []<-chan struct{}{serveReady, startupHead} {
					select {
					case <-ready:
					case <-ctx.Done():
						return ports.PTYEvent{}, ctx.Err()
					}
				}
				return ports.PTYEvent{}, primary
			}).Once()
			ptyCloseErr := errors.New("pty close")
			ptyClosed := make(chan struct{})
			pty.EXPECT().Close(mock.Anything).Run(func(context.Context) {
				events.add("pty.close")
				close(ptyClosed)
			}).Return(ptyCloseErr).Once()

			clock := portsmocks.NewMockClock(t)
			deps := sessionDependencies{
				clock: clock,
				openStore: func() (ports.SessionStore, error) {
					events.add("store.open")
					return store, nil
				},
				newAuthority: func(store ports.SessionStore) (*usecase.SessionAuthority, error) {
					events.add("authority.new")
					return usecase.NewSessionAuthority(store)
				},
				newPTYRuntime: func() (ports.PTYRuntime, error) {
					events.add("pty.new")
					return pty, nil
				},
				newRuntime: func(ctx context.Context, authority *usecase.SessionAuthority, pty ports.PTYRuntime, clock ports.Clock) (sessionRuntime, error) {
					events.add("runtime.new")
					runtime, err := usecase.NewSessionRuntime(ctx, authority, pty, clock)
					if err != nil {
						return sessionRuntime{}, err
					}
					return sessionRuntime{service: runtime, done: runtime.Done(), err: runtime.Err, close: runtime.Close}, nil
				},
			}
			serveDone := make(chan struct{})
			stopRequested := make(chan struct{})
			var serveContext context.Context
			stopErr := errors.New("server stop")
			serverCloseErr := errors.New("server close")
			deps.newServer = func(ports.SessionService, ports.Clock) (sessionServer, error) {
				events.add("server.new")
				return sessionServer{
					serve: func(serveCtx context.Context) error {
						serveContext = serveCtx
						events.add("server.serve")
						close(serveReady)
						select {
						case <-stopRequested:
						case <-serveCtx.Done():
						}
						events.add("server.serve.done")
						close(serveDone)
						return nil
					},
					stop: func(context.Context) error {
						events.add("server.stop")
						if serveContext.Err() != nil {
							t.Error("server context canceled before server Stop")
						}
						select {
						case <-ptyClosed:
							t.Error("PTY closed before server Stop")
						case <-storeClosed:
							t.Error("store closed before server Stop")
						default:
						}
						close(stopRequested)
						<-serveDone
						return stopErr
					},
					close: func() error {
						events.add("server.close")
						return serverCloseErr
					},
				}, nil
			}

			err := runSession(ctx, nil, deps)

			wantEvents := []string{"store.open", "authority.new", "pty.new", "runtime.new", "server.new", "server.serve", "server.stop", "server.serve.done", "pty.close", "authority.close", "server.close"}
			if got := events.snapshot(); !reflect.DeepEqual(got, wantEvents) {
				t.Fatalf("events = %#v, want %#v", got, wantEvents)
			}
			for _, want := range []error{primary, stopErr, ptyCloseErr, storeCloseErr, serverCloseErr} {
				if !errors.Is(err, want) {
					t.Errorf("runSession() error %v does not retain %v", err, want)
				}
			}
			if err == nil || err.Error() != primary.Error() {
				t.Fatalf("runSession() primary = %v, want %v", err, primary)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { tt.check(t) })
	}
}

func TestRunSessionArguments(t *testing.T) {
	tests := []struct {
		name string
		args []string
	}{
		{name: "unknown flag", args: []string{"--test"}},
		{name: "positional argument", args: []string{"unexpected"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			called := false
			deps := sessionDependencies{openStore: func() (ports.SessionStore, error) {
				called = true
				return nil, nil
			}}
			err := runSession(context.Background(), tt.args, deps)
			if !errors.Is(err, errSessionArguments) {
				t.Fatalf("runSession() error = %v, want %v", err, errSessionArguments)
			}
			if called {
				t.Fatal("runSession opened resources for invalid arguments")
			}
		})
	}
}

func TestRunCompositor(t *testing.T) {
	dialErr := errors.New("dial")
	serveErr := errors.New("serve")
	closeErr := errors.New("close")
	tests := []struct {
		name        string
		args        []string
		ctx         func() context.Context
		dialErr     error
		serveErr    error
		closeErr    error
		wantPrimary error
		wantEvents  []string
	}{
		{
			name:        "unknown arguments",
			args:        []string{"--test"},
			ctx:         context.Background,
			wantPrimary: errCompositorArguments,
		},
		{
			name:        "dial failure",
			ctx:         context.Background,
			dialErr:     dialErr,
			wantPrimary: dialErr,
			wantEvents:  []string{"client.dial"},
		},
		{
			name: "signal cancellation is clean",
			ctx: func() context.Context {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx
			},
			wantEvents: []string{"client.dial", "client.serve", "client.close"},
		},
		{
			name:        "serve error remains primary",
			ctx:         context.Background,
			serveErr:    serveErr,
			closeErr:    closeErr,
			wantPrimary: serveErr,
			wantEvents:  []string{"client.dial", "client.serve", "client.close"},
		},
		{
			name:        "close error is returned after clean serve",
			ctx:         context.Background,
			closeErr:    closeErr,
			wantPrimary: closeErr,
			wantEvents:  []string{"client.dial", "client.serve", "client.close"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var events []string
			deps := compositorDependencies{
				clock: portsmocks.NewMockClock(t),
				dial: func(context.Context, ports.Clock) (compositorClient, error) {
					events = append(events, "client.dial")
					if tt.dialErr != nil {
						return compositorClient{}, tt.dialErr
					}
					return compositorClient{
						serve: func(ctx context.Context) error {
							events = append(events, "client.serve")
							if tt.serveErr != nil {
								return tt.serveErr
							}
							return ctx.Err()
						},
						close: func() error {
							events = append(events, "client.close")
							return tt.closeErr
						},
					}, nil
				},
			}

			err := runCompositor(tt.ctx(), tt.args, deps)

			if !reflect.DeepEqual(events, tt.wantEvents) {
				t.Fatalf("events = %#v, want %#v", events, tt.wantEvents)
			}
			if tt.wantPrimary == nil {
				if err != nil {
					t.Fatalf("runCompositor() error = %v", err)
				}
				return
			}
			if err == nil || err.Error() != tt.wantPrimary.Error() || !errors.Is(err, tt.wantPrimary) {
				t.Fatalf("runCompositor() error = %v, want primary %v", err, tt.wantPrimary)
			}
			if tt.closeErr != nil && !errors.Is(err, tt.closeErr) {
				t.Fatalf("runCompositor() error = %v does not retain close error %v", err, tt.closeErr)
			}
		})
	}
}

type testEventLog struct {
	mu     sync.Mutex
	events []string
}

func (log *testEventLog) add(event string) {
	log.mu.Lock()
	defer log.mu.Unlock()
	log.events = append(log.events, event)
}

func (log *testEventLog) snapshot() []string {
	log.mu.Lock()
	defer log.mu.Unlock()
	return append([]string(nil), log.events...)
}

func mustEmptySnapshot(t *testing.T) *domain.Snapshot {
	t.Helper()
	snapshot, err := domain.NewSnapshot(0, nil)
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func inertSessionDependencies(t *testing.T, events *[]string) sessionDependencies {
	store := portsmocks.NewMockSessionStore(t)
	snapshot, err := domain.NewSnapshot(0, nil)
	if err != nil {
		t.Fatal(err)
	}
	store.EXPECT().Load().Return(ports.PersistedState{Snapshot: snapshot, AllocatorNext: 1}, nil).Maybe()
	store.EXPECT().Close().Run(func() { *events = append(*events, "authority.close") }).Return(nil).Maybe()
	pty := portsmocks.NewMockPTYRuntime(t)
	pty.EXPECT().Close(mock.Anything).Run(func(context.Context) { *events = append(*events, "pty.close") }).Return(nil).Maybe()
	service := portsmocks.NewMockSessionService(t)
	neverDone := make(chan struct{})
	return sessionDependencies{
		clock: portsmocks.NewMockClock(t),
		openStore: func() (ports.SessionStore, error) {
			*events = append(*events, "store.open")
			return store, nil
		},
		newAuthority: func(store ports.SessionStore) (*usecase.SessionAuthority, error) {
			*events = append(*events, "authority.new")
			return usecase.NewSessionAuthority(store)
		},
		newPTYRuntime: func() (ports.PTYRuntime, error) {
			*events = append(*events, "pty.new")
			return pty, nil
		},
		newRuntime: func(context.Context, *usecase.SessionAuthority, ports.PTYRuntime, ports.Clock) (sessionRuntime, error) {
			*events = append(*events, "runtime.new")
			return sessionRuntime{
				service: service,
				done:    neverDone,
				err:     func() error { return nil },
				close: func(context.Context) error {
					*events = append(*events, "runtime.close")
					return nil
				},
			}, nil
		},
		newServer: func(ports.SessionService, ports.Clock) (sessionServer, error) {
			*events = append(*events, "server.new")
			return sessionServer{}, nil
		},
	}
}
