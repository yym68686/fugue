// Package kubesession owns the Controller's namespaced Kubernetes client cache.
package kubesession

import (
	"strings"
	"sync"
)

// Clients caches successful client construction. Its zero value is ready to
// use. Kubernetes clients are shared for requests in that namespace.
type Clients[T any] struct {
	mu   sync.Mutex
	byNS map[string]*T
}

func (c *Clients[T]) ForNamespace(namespace string, create func(string) (*T, error)) (*T, error) {
	namespace = strings.TrimSpace(namespace)
	c.mu.Lock()
	cached := c.byNS[namespace]
	c.mu.Unlock()
	if cached != nil {
		return cached, nil
	}

	// Construction may read credentials or use an injected factory. Never
	// hold the cache lock across it or cache a failed construction.
	client, err := create(namespace)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if cached := c.byNS[namespace]; cached != nil {
		return cached, nil
	}
	if client != nil {
		if c.byNS == nil {
			c.byNS = make(map[string]*T)
		}
		c.byNS[namespace] = client
	}
	return client, nil
}
