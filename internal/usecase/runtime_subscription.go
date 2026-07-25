package usecase

import (
	"context"
	"errors"
	"sync"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
)

const maxSubscriberEvents = 1024

type sessionSubscription struct {
	runtime     *SessionRuntime
	id          uint64
	state       ports.PersistedState
	ptys        ports.PTYBaseline
	barrier     uint64
	watermarks  map[domain.ObjectID]uint64
	events      chan ports.SessionEvent
	requestOnce sync.Once
	releaseOnce sync.Once
}

func (s *sessionSubscription) State() ports.PersistedState {
	state, err := copyPersistedState(s.state)
	if err != nil {
		return ports.PersistedState{}
	}
	return state
}

func (s *sessionSubscription) PTYs() ports.PTYBaseline           { return s.ptys }
func (s *sessionSubscription) Barrier() uint64                   { return s.barrier }
func (s *sessionSubscription) Events() <-chan ports.SessionEvent { return s.events }

func (s *sessionSubscription) Close() error {
	s.requestOnce.Do(func() {
		_, _ = s.runtime.call(context.Background(), runtimeRequest{kind: runtimeUnsubscribe, subscriber: s.id})
	})
	return nil
}

func (s *sessionSubscription) closeInternal() {
	s.releaseOnce.Do(func() {
		close(s.events)
		s.ptys.Release()
	})
}

func (r *SessionRuntime) newSubscription(ctx context.Context) (*sessionSubscription, error) {
	state, err := r.authority.Current()
	if err != nil {
		return nil, err
	}
	baseline, err := r.pty.Baseline(ctx)
	if err != nil {
		if ports.RuntimeCodeOf(err) == ports.RuntimeOverflow {
			return nil, ports.NewRuntimeError(ports.ClientBusy, err)
		}
		return nil, err
	}
	if baseline == nil {
		return nil, ports.NewRuntimeError(ports.RuntimeInvariant, errors.New("nil pty baseline"))
	}
	if err := ctx.Err(); err != nil {
		baseline.Release()
		return nil, err
	}
	watermarks := make(map[domain.ObjectID]uint64)
	for _, replay := range baseline.Replays() {
		watermarks[replay.PTYID] = replay.NextOffset
	}
	if err := ctx.Err(); err != nil {
		baseline.Release()
		return nil, err
	}
	r.nextSubscriptionID++
	if r.nextSubscriptionID == 0 {
		baseline.Release()
		return nil, ports.NewRuntimeError(ports.RuntimeInvariant, errors.New("subscription id overflow"))
	}
	subscription := &sessionSubscription{
		runtime:    r,
		id:         r.nextSubscriptionID,
		state:      state,
		ptys:       baseline,
		barrier:    r.sequence,
		watermarks: watermarks,
		events:     make(chan ports.SessionEvent, maxSubscriberEvents),
	}
	r.subscriptions[subscription.id] = subscription
	kind := ports.SessionEventRuntimeReady
	if r.state != ports.RuntimeReady {
		kind = ports.SessionEventRuntimeDegraded
	}
	if r.sequence == ^uint64(0) {
		r.closeSubscription(subscription.id)
		return nil, ports.NewRuntimeError(ports.RuntimeInvariant, errors.New("session event sequence overflow"))
	}
	r.sequence++
	subscription.events <- ports.SessionEvent{
		Sequence:           r.sequence,
		Kind:               kind,
		Runtime:            r.state,
		ErrCode:            r.healthErrCode,
		PersistenceErrCode: r.healthPersistCode,
		RetryAfter:         r.healthRetryAfter,
	}
	return subscription, nil
}

func (r *SessionRuntime) closeSubscription(id uint64) {
	subscription, exists := r.subscriptions[id]
	if !exists {
		return
	}
	delete(r.subscriptions, id)
	subscription.closeInternal()
}

func (r *SessionRuntime) publishSnapshot(state ports.PersistedState) error {
	return r.publishEvent(ports.SessionEvent{Kind: ports.SessionEventSnapshotChanged, State: state})
}

func (r *SessionRuntime) publishEvent(event ports.SessionEvent) error {
	if r.sequence == ^uint64(0) {
		return ports.NewRuntimeError(ports.RuntimeInvariant, errors.New("session event sequence overflow"))
	}
	r.sequence++
	event.Sequence = r.sequence
	for id, subscription := range r.subscriptions {
		if event.Kind == ports.SessionEventSnapshotChanged && len(subscription.events) != 0 {
			delete(r.subscriptions, id)
			subscription.closeInternal()
			continue
		}
		owned, publish, err := eventForSubscriber(event, subscription.watermarks)
		if err != nil {
			return err
		}
		if !publish {
			continue
		}
		select {
		case subscription.events <- owned:
		default:
			delete(r.subscriptions, id)
			subscription.closeInternal()
		}
	}
	return nil
}

func eventForSubscriber(event ports.SessionEvent, watermarks map[domain.ObjectID]uint64) (ports.SessionEvent, bool, error) {
	owned := event
	if event.Kind != ports.SessionEventPTYOutput {
		return owned, true, nil
	}
	output := event.Output
	end := output.Offset + uint64(len(output.Data))
	if end < output.Offset {
		return ports.SessionEvent{}, false, ports.NewRuntimeError(ports.RuntimeInvariant, errors.New("pty output offset overflow"))
	}
	watermark := watermarks[output.PTYID]
	if end <= watermark {
		return ports.SessionEvent{}, false, nil
	}
	data := output.Data
	if output.Offset < watermark {
		trim := watermark - output.Offset
		data = data[trim:]
		output.Offset = watermark
	}
	output.Data = append([]byte(nil), data...)
	owned.Output = output
	watermarks[output.PTYID] = end
	return owned, true, nil
}
