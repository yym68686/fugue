package producerobservation

import (
	"context"
	"fmt"
	"slices"
	"sync"

	"fugue/internal/model"
	"fugue/internal/platformproducer"
)

type ParticipantStore interface {
	RegisterProducerCaptureParticipant(context.Context, platformproducer.CaptureParticipant, model.Principal) error
	AddProducerCaptureParticipantScopes(context.Context, platformproducer.CaptureParticipant, model.Principal) (platformproducer.CaptureParticipant, error)
	GetProducerCaptureParticipant(context.Context, string, model.Principal) (platformproducer.CaptureParticipant, error)
	BeginProducerCapture(context.Context, string, string, model.PlatformPublicationPrecondition, model.Principal) (platformproducer.CaptureWork, bool, error)
	FinishProducerCapture(context.Context, platformproducer.CaptureWork, model.Principal) error
	CloseProducerCaptureParticipant(context.Context, platformproducer.CaptureParticipant, model.Principal) error
}

// Local join state never replaces durable tickets. An unsuccessful completion
// can join locally while its persisted ticket still refuses participant close.
type captureParticipant struct {
	store    ParticipantStore
	identity platformproducer.CaptureParticipant
	mu       sync.Mutex
	closing  bool
	closed   bool
	active   int
	drained  chan struct{}
}

func newCaptureParticipant(ctx context.Context, db ParticipantStore, bootID string, scopes []string) (*captureParticipant, error) {
	if db == nil {
		return nil, fmt.Errorf("capture participant store unavailable")
	}
	p := &captureParticipant{store: db, identity: platformproducer.CaptureParticipant{ID: bootID, Scopes: append([]string(nil), scopes...)}, drained: make(chan struct{})}
	if err := db.RegisterProducerCaptureParticipant(ctx, p.identity, platformproducer.Principal()); err != nil {
		return nil, err // uncertain enrollment never grants capture
	}
	return p, nil
}

func (p *captureParticipant) admit(ctx context.Context, scope string, policy model.PlatformPublicationPrecondition) (func(context.Context) error, bool, error) {
	p.mu.Lock()
	if p.closing {
		p.mu.Unlock()
		return nil, false, fmt.Errorf("capture participant is closing")
	}
	// Reserve the local attempt before I/O, so close can join it without
	// holding a non-cancelable mutex behind a slow/uncertain admission commit.
	p.active++
	known := slices.Contains(p.identity.Scopes, scope)
	p.mu.Unlock()
	if !known {
		registered, err := p.store.AddProducerCaptureParticipantScopes(ctx, platformproducer.CaptureParticipant{ID: p.identity.ID, Scopes: []string{scope}}, platformproducer.Principal())
		if err != nil {
			p.finishLocal()
			return nil, false, err // uncertain enrollment never grants capture
		}
		if registered.ID != p.identity.ID || !slices.Contains(registered.Scopes, scope) {
			p.finishLocal()
			return nil, false, fmt.Errorf("capture scope enrollment returned an unbound identity")
		}
		p.mu.Lock()
		// Concurrent extensions can return different serialized snapshots. A
		// late older reply must not erase a scope learned by another admission.
		for _, registeredScope := range registered.Scopes {
			if !slices.Contains(p.identity.Scopes, registeredScope) {
				p.identity.Scopes = append(p.identity.Scopes, registeredScope)
			}
		}
		slices.Sort(p.identity.Scopes)
		p.mu.Unlock()
	}
	work, deferred, err := p.store.BeginProducerCapture(ctx, p.identity.ID, scope, policy, platformproducer.Principal())
	if err != nil || deferred {
		p.finishLocal()
		return nil, deferred, err
	}
	if work.ID == "" || work.ParticipantID != p.identity.ID || work.Scope != scope || work.Policy != policy {
		p.finishLocal()
		return nil, false, fmt.Errorf("capture admission returned an unbound ticket")
	}
	var once sync.Once
	return func(exitCtx context.Context) error {
		result := fmt.Errorf("capture completion handle already consumed")
		once.Do(func() {
			result = p.store.FinishProducerCapture(exitCtx, work, platformproducer.Principal())
			p.finishLocal()
		})
		return result
	}, false, nil
}

func (p *captureParticipant) finishLocal() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.active--
	if p.closing && p.active == 0 {
		close(p.drained)
	}
}

func (p *captureParticipant) close(ctx context.Context) error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	if !p.closing {
		p.closing = true
		if p.active == 0 {
			close(p.drained)
		}
	}
	p.mu.Unlock()
	select {
	case <-ctx.Done():
		return ctx.Err() // no cancellation of the already admitted work
	case <-p.drained:
	}
	// An enrollment may have committed while its response was lost. Refresh
	// the complete durable scope set after local attempts join; cached scopes
	// cannot prove an exact exit. No new admission can start once closing.
	registered, err := p.store.GetProducerCaptureParticipant(ctx, p.identity.ID, platformproducer.Principal())
	if err != nil {
		return err
	}
	if registered.ID != p.identity.ID {
		return fmt.Errorf("capture participant exit returned an unbound identity")
	}
	if err := p.store.CloseProducerCaptureParticipant(ctx, registered, platformproducer.Principal()); err != nil {
		return err
	}
	p.mu.Lock()
	p.identity.Scopes = slices.Clone(registered.Scopes)
	p.closed = true
	p.mu.Unlock()
	return nil
}

func (p *captureParticipant) observation() *Participant {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return &Participant{
		ID: p.identity.ID, Scopes: slices.Clone(p.identity.Scopes), LocalAttempts: p.active,
		Closing: p.closing, Closed: p.closed,
	}
}
