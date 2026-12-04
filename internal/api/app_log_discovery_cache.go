package api

import (
	"context"
	"slices"
	"sync"
	"time"
)

const (
	runtimeLogDiscoveryMaxScopes = 512
	runtimeLogDiscoveryTimeout   = 4 * time.Second
)

type runtimeLogDiscoveryKey struct{ namespace, selector string }

type runtimeLogDiscoveryResult struct {
	done    chan struct{}
	expires time.Time // guarded by the cache mutex; zero while the lookup is in flight
	pods    []kubePodInfo
	err     error
}

// Share only Pod discovery, never a client's cursor, permissions, or stream.
// The owning handler must authorize the app and derive the selector first.
type runtimeLogDiscoveryCache struct {
	mu      sync.Mutex
	byScope map[runtimeLogDiscoveryKey]*runtimeLogDiscoveryResult
}

func (c *runtimeLogDiscoveryCache) list(ctx context.Context, client appLogsClient, namespace, selector string, ttl time.Duration) ([]kubePodInfo, error) {
	key := runtimeLogDiscoveryKey{namespace, selector}
	c.mu.Lock()
	now := time.Now()
	entry := c.byScope[key]
	if entry == nil || (!entry.expires.IsZero() && !now.Before(entry.expires)) {
		if len(c.byScope) >= runtimeLogDiscoveryMaxScopes {
			for k, v := range c.byScope {
				if !v.expires.IsZero() && !now.Before(v.expires) {
					delete(c.byScope, k)
				}
			}
		}
		if len(c.byScope) >= runtimeLogDiscoveryMaxScopes {
			c.mu.Unlock()
			bounded, cancel := context.WithTimeout(ctx, runtimeLogDiscoveryTimeout)
			defer cancel()
			return client.listPodsBySelector(bounded, namespace, selector)
		}
		if c.byScope == nil {
			c.byScope = make(map[runtimeLogDiscoveryKey]*runtimeLogDiscoveryResult)
		}
		entry = &runtimeLogDiscoveryResult{done: make(chan struct{})}
		c.byScope[key] = entry
		go c.load(context.WithoutCancel(ctx), client, key, entry, ttl)
	}
	c.mu.Unlock()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-entry.done:
		// Each stream sorts/selects its own slice. Nested Pod fields are read-only.
		return slices.Clone(entry.pods), entry.err
	}
}

func (c *runtimeLogDiscoveryCache) load(parent context.Context, client appLogsClient, key runtimeLogDiscoveryKey, entry *runtimeLogDiscoveryResult, ttl time.Duration) {
	ctx, cancel := context.WithTimeout(parent, runtimeLogDiscoveryTimeout)
	defer cancel()
	pods, err := client.listPodsBySelector(ctx, key.namespace, key.selector)
	c.mu.Lock()
	defer c.mu.Unlock()
	entry.pods, entry.err = pods, err
	entry.expires = time.Now().Add(ttl)
	close(entry.done)
}
