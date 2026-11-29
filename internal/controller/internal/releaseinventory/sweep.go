package releaseinventory

import (
	"context"
	"errors"
	"net/url"
	"sync"
	"time"
)

const (
	maxSweepNamespaces = 8
	sweepNamespaceTTL  = 15 * time.Second
)

type sweep struct {
	mu         sync.Mutex
	namespaces map[string]*namespaceDiscovery
}

type namespaceDiscovery struct {
	mu       sync.Mutex
	initial  *initialInventory
	presence *Presence
	at       time.Time
}

type initialInventory struct {
	mu          sync.Mutex
	byNamespace map[string]*Inventory
}

type sweepKey struct{}
type initialKey struct{}
type discoveredKey struct{}

// WithSweep retains bounded discovery for one sweep without caching proof reads.
func WithSweep(ctx context.Context) context.Context {
	return context.WithValue(ctx, sweepKey{}, &sweep{namespaces: make(map[string]*namespaceDiscovery)})
}

func namespace(ctx context.Context, name string) *namespaceDiscovery {
	s, _ := ctx.Value(sweepKey{}).(*sweep)
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if entry := s.namespaces[name]; entry != nil {
		if time.Since(entry.at) < sweepNamespaceTTL {
			return entry
		}
		delete(s.namespaces, name)
	}
	if len(s.namespaces) >= maxSweepNamespaces {
		for key := range s.namespaces {
			delete(s.namespaces, key)
			break
		}
	}
	entry := &namespaceDiscovery{initial: &initialInventory{byNamespace: make(map[string]*Inventory)}, at: time.Now()}
	s.namespaces[name] = entry
	return entry
}

// WithInitial enables reuse for pre-drain discovery. Pass the parent context
// to Read for fresh proof after any observation or Kubernetes mutation.
func WithInitial(ctx context.Context) context.Context {
	if _, ok := ctx.Value(initialKey{}).(*initialInventory); ok {
		return ctx
	}
	return context.WithValue(ctx, initialKey{}, &initialInventory{byNamespace: make(map[string]*Inventory)})
}

func WithInitialDiscovery(ctx context.Context, name string) context.Context {
	if entry := namespace(ctx, name); entry != nil {
		return context.WithValue(ctx, initialKey{}, entry.initial)
	}
	return WithInitial(ctx)
}

func WithDiscovered(ctx context.Context, inv *Inventory) context.Context {
	return context.WithValue(ctx, discoveredKey{}, inv)
}

func Read(ctx context.Context, client Reader, name string) (*Inventory, error) {
	initial, _ := ctx.Value(initialKey{}).(*initialInventory)
	if initial == nil {
		return Fetch(ctx, client, name, false)
	}
	initial.mu.Lock()
	defer initial.mu.Unlock()
	if inventory := initial.byNamespace[name]; inventory != nil {
		return inventory, nil
	}
	if discovered, _ := ctx.Value(discoveredKey{}).(*Inventory); discovered != nil && discovered.namespace == name {
		initial.byNamespace[name] = discovered
		return discovered, nil
	}
	inv, err := Fetch(ctx, client, name, true)
	if err == nil {
		initial.byNamespace[name] = inv
	}
	return inv, err
}

type Presence struct {
	deployments, services map[string]bool
}

func (p *Presence) Has(deployment, service string) bool {
	return p.deployments[deployment] || p.services[service]
}

func ReadPresence(ctx context.Context, client Reader, name string) (*Presence, error) {
	entry := namespace(ctx, name)
	if entry != nil {
		entry.mu.Lock()
		defer entry.mu.Unlock()
		if entry.presence != nil {
			return entry.presence, nil
		}
	}
	ns := url.PathEscape(name)
	deployments, moreDeployments, err := client.ListReleaseObjects(ctx, "/apis/apps/v1/namespaces/"+ns+"/deployments", false)
	if err != nil {
		return nil, err
	}
	services, moreServices, err := client.ListReleaseObjects(ctx, "/api/v1/namespaces/"+ns+"/services", false)
	if err != nil {
		return nil, err
	}
	if moreDeployments || moreServices {
		return nil, errors.New("release resource presence is incomplete (continued list)")
	}
	presence := &Presence{deployments: make(map[string]bool), services: make(map[string]bool)}
	for _, deployment := range deployments {
		presence.deployments[field(metadata(deployment), "name")] = true
	}
	for _, service := range services {
		presence.services[field(metadata(service), "name")] = true
	}
	if entry != nil {
		entry.presence = presence
	}
	return presence, nil
}
