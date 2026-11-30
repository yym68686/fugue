package producerobservation

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"fugue/internal/model"
)

type Admission func(context.Context, string, model.PlatformPublicationPrecondition) (func(context.Context) error, bool, error)

type Capture struct {
	setup       sync.Mutex
	started     bool
	runtime     *Runtime
	participant atomic.Pointer[captureParticipant]
}

func (c *Capture) Runtime() *Runtime {
	c.setup.Lock()
	defer c.setup.Unlock()
	return c.runtimeLocked()
}

func (c *Capture) runtimeLocked() *Runtime {
	if c.runtime == nil {
		c.runtime = New()
	}
	return c.runtime
}

func (c *Capture) Start() {
	c.setup.Lock()
	defer c.setup.Unlock()
	c.started = true
}

// Configure is private preparation for an already authorized external
// enrollment protocol. NewServer and startup do not call it.
func (c *Capture) Configure(ctx context.Context, db ParticipantStore, scopes []string) error {
	c.setup.Lock()
	defer c.setup.Unlock()
	if c.started || c.participant.Load() != nil {
		return fmt.Errorf("capture enrollment must precede producer start")
	}
	p, err := newCaptureParticipant(ctx, db, c.runtimeLocked().BootID(), scopes)
	if err != nil {
		return err
	}
	c.participant.Store(p)
	return nil
}

func (c *Capture) Admission() Admission {
	if p := c.participant.Load(); p != nil {
		return p.admit
	}
	return nil
}

func (c *Capture) Close(ctx context.Context) error {
	p := c.participant.Load()
	if p == nil {
		return nil
	}
	exitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	return p.close(exitCtx)
}

// Observe performs no database or network I/O and declines to wait for setup.
func (c *Capture) Observe(ctx context.Context) (any, error) {
	if ctx == nil || ctx.Err() != nil {
		return nil, fmt.Errorf("producer runtime observation context unavailable")
	}
	if !c.setup.TryLock() {
		return nil, fmt.Errorf("producer runtime setup is busy")
	}
	defer c.setup.Unlock()
	if c.runtime == nil {
		return nil, fmt.Errorf("producer runtime tracking unavailable")
	}
	p := c.participant.Load()
	return c.runtime.Snapshot(c.started, p != nil, p.observation), nil
}
