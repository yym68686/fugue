package clusterinventory

import (
	"context"
	"time"

	"fugue/internal/api/internal/responsecache"
)

const (
	FreshFor     = 30 * time.Second
	maxStaleness = 5 * time.Minute
	warmInterval = 25 * time.Second
	snapshotKey  = "inventory"
)

type Inventory[T any] struct {
	cache responsecache.Cache[T]
	now   func() time.Time
}

func New[T any](freshFor time.Duration, now func() time.Time) Inventory[T] {
	return Inventory[T]{cache: responsecache.New[T](freshFor, now), now: now}
}

type Source[T any] struct {
	Fetch     func(context.Context) (T, error)
	Reconcile func(T) (T, error)
	Report    func(error)
}

func (i *Inventory[T]) Read(ctx context.Context, source Source[T]) (T, error) {
	if snapshot, ok := i.cache.Entry(snapshotKey); ok {
		clock := i.now
		if clock == nil {
			clock = time.Now
		}
		now := clock()
		if now.Before(snapshot.ExpiresAt) {
			return snapshot.Value, nil
		}
		if now.Before(snapshot.ExpiresAt.Add(maxStaleness)) {
			i.refreshAsync(context.Background(), source)
			return snapshot.Value, nil
		}
	}
	return i.Load(ctx, source.Fetch)
}

func (i *Inventory[T]) Load(ctx context.Context, fetch func(context.Context) (T, error)) (T, error) {
	return i.cache.Load(snapshotKey, func() (T, error) { return fetch(ctx) })
}

func (i *Inventory[T]) Get() (T, bool) { return i.cache.Get(snapshotKey) }
func (i *Inventory[T]) Set(value T)    { i.cache.Set(snapshotKey, value) }
func (i *Inventory[T]) Invalidate()    { i.cache.Clear(snapshotKey) }

func (i *Inventory[T]) HasSnapshot() bool {
	_, ok := i.cache.Entry(snapshotKey)
	return ok
}

func (i *Inventory[T]) Start(ctx context.Context, source Source[T]) <-chan struct{} {
	// Register the first flight before other API warmers can read inventory.
	first := i.refreshAsync(ctx, source)
	done := make(chan struct{})
	go func() {
		defer close(done)
		<-first
		ticker := time.NewTicker(warmInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if ctx.Err() == nil {
					<-i.refreshAsync(ctx, source)
				}
			}
		}
	}()
	return done
}

func (i *Inventory[T]) refreshAsync(ctx context.Context, source Source[T]) <-chan struct{} {
	result := i.cache.RefreshAsync(snapshotKey, func() (T, error) {
		value, err := source.Fetch(ctx)
		if err != nil {
			return value, err
		}
		value, err = source.Reconcile(value)
		if err != nil {
			return value, err
		}
		// Readers use publication as the completed-reconciliation signal.
		i.cache.Set(snapshotKey, value)
		return value, nil
	})
	done := make(chan struct{})
	go func() {
		defer close(done)
		if completed := <-result; completed.Err != nil && source.Report != nil {
			source.Report(completed.Err)
		}
	}()
	return done
}
