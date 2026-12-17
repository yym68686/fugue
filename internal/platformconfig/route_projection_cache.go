package platformconfig

import (
	"crypto/sha256"
	"encoding/binary"
	"sync"

	"fugue/internal/model"

	"golang.org/x/sync/singleflight"
)

// Cache only the pure deterministic route projection of an artifact's actual
// content tree. Artifact integrity, signing keys, active release selection and
// expected consumer membership are still verified by callers on every request.
var routeProjectionCache = newRouteArtifactProjectionCache(64)

type routeArtifactProjectionCache struct {
	mu      sync.RWMutex
	entries map[[32]byte]model.EdgeRouteIntentSnapshot
	ring    [][32]byte
	next    int
	limit   int
	flights singleflight.Group
}

func newRouteArtifactProjectionCache(limit int) *routeArtifactProjectionCache {
	return &routeArtifactProjectionCache{
		entries: make(map[[32]byte]model.EdgeRouteIntentSnapshot, limit),
		limit:   limit,
	}
}

func routeProjectionCacheKey(artifact model.PlatformArtifact) ([32]byte, bool) {
	if artifact.Content == nil {
		return [32]byte{}, false
	}
	contentKey, _, ok := fingerprintPolicyTree(artifact.Content, true)
	if !ok {
		return [32]byte{}, false
	}
	h := sha256.New()
	_, _ = h.Write([]byte("fugue-route-projection/v1\x00"))
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], uint64(len(artifact.Generation)))
	_, _ = h.Write(buf[:])
	_, _ = h.Write([]byte(artifact.Generation))
	if artifact.CreatedAt.IsZero() {
		_, _ = h.Write([]byte{0})
	} else {
		_, _ = h.Write([]byte{1})
		ts, err := artifact.CreatedAt.MarshalBinary()
		if err != nil {
			return [32]byte{}, false
		}
		binary.LittleEndian.PutUint64(buf[:], uint64(len(ts)))
		_, _ = h.Write(buf[:])
		_, _ = h.Write(ts)
	}
	_, _ = h.Write(contentKey[:])
	var key [32]byte
	h.Sum(key[:0])
	return key, true
}

func (c *routeArtifactProjectionCache) get(key [32]byte) (model.EdgeRouteIntentSnapshot, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	snapshot, ok := c.entries[key]
	if !ok {
		return model.EdgeRouteIntentSnapshot{}, false
	}
	return CloneRouteProjection(snapshot), true
}

func (c *routeArtifactProjectionCache) put(key [32]byte, snapshot model.EdgeRouteIntentSnapshot) {
	if c.limit <= 0 {
		return
	}
	stored := CloneRouteProjection(snapshot)
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.entries[key]; exists {
		return
	}
	if len(c.ring) < c.limit {
		c.ring = append(c.ring, key)
	} else {
		delete(c.entries, c.ring[c.next])
		c.ring[c.next] = key
		c.next = (c.next + 1) % c.limit
	}
	c.entries[key] = stored
}

func (c *routeArtifactProjectionCache) load(artifact model.PlatformArtifact, compute func() (model.EdgeRouteIntentSnapshot, error)) (model.EdgeRouteIntentSnapshot, error) {
	key, ok := routeProjectionCacheKey(artifact)
	if !ok {
		return compute()
	}
	// Non-JSON inputs above retain the ordinary direct compiler semantics.
	// JSON artifacts always cross the same copy boundary, including the
	// established distinction between null and empty lists in signed JSON.
	if c.limit <= 0 {
		snapshot, err := compute()
		if err != nil {
			return model.EdgeRouteIntentSnapshot{}, err
		}
		return CloneRouteProjection(snapshot), nil
	}
	if cached, found := c.get(key); found {
		return cached, nil
	}
	value, err, _ := c.flights.Do(string(key[:]), func() (any, error) {
		if cached, found := c.get(key); found {
			return cached, nil
		}
		computed, err := compute()
		if err != nil {
			return model.EdgeRouteIntentSnapshot{}, err
		}
		c.put(key, computed)
		return CloneRouteProjection(computed), nil
	})
	if err != nil {
		return model.EdgeRouteIntentSnapshot{}, err
	}
	return CloneRouteProjection(value.(model.EdgeRouteIntentSnapshot)), nil
}

// CloneRouteProjection gives each consumer its own mutable routes. The
// caller must bind the current release after reading the projection.
func CloneRouteProjection(in model.EdgeRouteIntentSnapshot) model.EdgeRouteIntentSnapshot {
	out := in
	out.TrafficRelease = nil
	if in.Routes != nil {
		out.Routes = make([]model.EdgeRouteIntent, len(in.Routes))
		for i, route := range in.Routes {
			cloned := route
			if route.Upstreams != nil {
				cloned.Upstreams = append([]model.EdgeRouteUpstream(nil), route.Upstreams...)
				for j, upstream := range route.Upstreams {
					if upstream.OriginBinding != nil {
						binding := *upstream.OriginBinding
						cloned.Upstreams[j].OriginBinding = &binding
					}
				}
			}
			if route.RequestBodyPolicies != nil {
				cloned.RequestBodyPolicies = model.CloneEdgeRequestBodyPolicies(route.RequestBodyPolicies)
			}
			if route.ExcludedEdgeIDs != nil {
				cloned.ExcludedEdgeIDs = append([]string(nil), route.ExcludedEdgeIDs...)
			}
			if route.ExcludedEdgeGroupIDs != nil {
				cloned.ExcludedEdgeGroupIDs = append([]string(nil), route.ExcludedEdgeGroupIDs...)
			}
			if route.ExclusionExpiresAt != nil {
				ts := *route.ExclusionExpiresAt
				cloned.ExclusionExpiresAt = &ts
			}
			out.Routes[i] = cloned
		}
	}
	if in.TLSAllowlist != nil {
		out.TLSAllowlist = append([]model.EdgeTLSAllowlistEntry(nil), in.TLSAllowlist...)
	}
	if in.CachePolicies != nil {
		out.CachePolicies = make([]model.CachePolicy, len(in.CachePolicies))
		for i, cp := range in.CachePolicies {
			cloned := cp
			if cp.PathPatterns != nil {
				cloned.PathPatterns = append([]string(nil), cp.PathPatterns...)
			}
			if cp.MethodAllowlist != nil {
				cloned.MethodAllowlist = append([]string(nil), cp.MethodAllowlist...)
			}
			if cp.StatusAllowlist != nil {
				cloned.StatusAllowlist = append([]int(nil), cp.StatusAllowlist...)
			}
			if cp.VaryAllowlist != nil {
				cloned.VaryAllowlist = append([]string(nil), cp.VaryAllowlist...)
			}
			out.CachePolicies[i] = cloned
		}
	}
	return out
}
