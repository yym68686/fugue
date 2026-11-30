package responsecache

import (
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
)

type Cache[T any] struct {
	ttl   time.Duration
	now   func() time.Time
	mu    sync.RWMutex
	byKey map[string]Entry[T]
	group singleflight.Group
}

type Entry[T any] struct {
	Value     T
	ExpiresAt time.Time
}

func New[T any](ttl time.Duration, now func() time.Time) Cache[T] {
	if now == nil {
		now = time.Now
	}
	return Cache[T]{
		ttl:   ttl,
		now:   now,
		byKey: make(map[string]Entry[T]),
	}
}

// Entry returns a published entry including its expiry, for callers with a stale-read policy.
func (c *Cache[T]) Entry(key string) (Entry[T], bool) {
	if c == nil {
		return Entry[T]{}, false
	}

	c.mu.RLock()
	entry, ok := c.byKey[key]
	c.mu.RUnlock()
	return entry, ok
}

func (c *Cache[T]) Get(key string) (T, bool) {
	var zero T
	entry, ok := c.Entry(key)
	if !ok || c.now().After(entry.ExpiresAt) {
		return zero, false
	}
	return entry.Value, true
}

func (c *Cache[T]) Set(key string, value T) {
	c.SetUnlessUpdatedAfter(key, value, time.Time{})
}

// A background read must not overwrite a response published while it was
// running. A zero start time keeps the normal unconditional set behavior.
func (c *Cache[T]) SetUnlessUpdatedAfter(key string, value T, started time.Time) {
	if c == nil || key == "" || c.ttl <= 0 {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if current, ok := c.byKey[key]; ok && !started.IsZero() && current.ExpiresAt.Add(-c.ttl).After(started) {
		return
	}
	if c.byKey == nil {
		c.byKey = make(map[string]Entry[T])
	}
	c.byKey[key] = Entry[T]{
		Value:     value,
		ExpiresAt: c.now().Add(c.ttl),
	}
}

func (c *Cache[T]) Clear(key string) {
	if c == nil || key == "" {
		return
	}

	c.mu.Lock()
	delete(c.byKey, key)
	c.mu.Unlock()
}

func (c *Cache[T]) Load(key string, load func() (T, error)) (T, error) {
	if value, ok := c.Get(key); ok {
		return value, nil
	}

	return c.Refresh(key, func() (T, error) {
		if value, ok := c.Get(key); ok {
			return value, nil
		}

		value, err := load()
		if err != nil {
			var zero T
			return zero, err
		}

		c.Set(key, value)
		return value, nil
	})
}

// Refresh shares an in-flight refresh while letting its caller decide when to publish.
func (c *Cache[T]) Refresh(key string, refresh func() (T, error)) (T, error) {
	raw, err, _ := c.group.Do(key, func() (any, error) { return refresh() })
	if err != nil {
		var zero T
		return zero, err
	}
	return raw.(T), nil
}

// RefreshAsync shares its flight with Refresh and Load.
func (c *Cache[T]) RefreshAsync(key string, refresh func() (T, error)) <-chan singleflight.Result {
	return c.group.DoChan(key, func() (any, error) { return refresh() })
}
