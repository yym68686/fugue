package routeartifact

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"sync"

	"fugue/internal/model"
	"fugue/internal/platformsafety"

	"golang.org/x/sync/singleflight"
)

// Cache only the pure deterministic ReleaseSet+child route projection and its
// projection digest. Artifact integrity, signing keys, active release selection,
// fencing tokens, gray canary resolution and expected consumer membership are
// always verified fresh on every ProjectRelease call.
var releaseProjectionCache = newReleaseProjectCache(64)

type cachedReleaseProjection struct {
	snapshot         model.EdgeRouteIntentSnapshot
	projectionDigest string
}

type releaseProjectCache struct {
	mu      sync.RWMutex
	entries map[[32]byte]cachedReleaseProjection
	ring    [][32]byte
	next    int
	limit   int
	flights singleflight.Group
}

func newReleaseProjectCache(limit int) *releaseProjectCache {
	return &releaseProjectCache{
		entries: make(map[[32]byte]cachedReleaseProjection, limit),
		limit:   limit,
	}
}

func releaseProjectionCacheKey(parent, child model.PlatformArtifact, scopeKey string) ([32]byte, bool) {
	parentFP, parentOK := platformsafety.FingerprintArtifactContent(parent.Content)
	childFP, childOK := platformsafety.FingerprintArtifactContent(child.Content)
	if !parentOK || !childOK {
		return [32]byte{}, false
	}
	parent.Content, child.Content = nil, nil
	parentEnv, err := json.Marshal(parent)
	if err != nil {
		return [32]byte{}, false
	}
	childEnv, err := json.Marshal(child)
	if err != nil {
		return [32]byte{}, false
	}
	h := sha256.New()
	_, _ = h.Write([]byte("fugue-route-release-projection/v1\x00"))
	var length [8]byte
	for _, raw := range [][]byte{parentFP[:], childFP[:], parentEnv, childEnv, []byte(scopeKey)} {
		binary.LittleEndian.PutUint64(length[:], uint64(len(raw)))
		_, _ = h.Write(length[:])
		_, _ = h.Write(raw)
	}
	var key [32]byte
	h.Sum(key[:0])
	return key, true
}

func (c *releaseProjectCache) get(key [32]byte) (cachedReleaseProjection, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	entry, ok := c.entries[key]
	if !ok {
		return cachedReleaseProjection{}, false
	}
	entry.snapshot = cloneSnapshotForRelease(entry.snapshot)
	return entry, true
}

func (c *releaseProjectCache) put(key [32]byte, entry cachedReleaseProjection) {
	if c.limit <= 0 {
		return
	}
	stored := cachedReleaseProjection{
		snapshot:         cloneSnapshotForRelease(entry.snapshot),
		projectionDigest: entry.projectionDigest,
	}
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

func (c *releaseProjectCache) load(parent, child model.PlatformArtifact, scopeKey string, compute func() (cachedReleaseProjection, error)) (cachedReleaseProjection, error) {
	if c == nil || c.limit <= 0 {
		return compute()
	}
	key, ok := releaseProjectionCacheKey(parent, child, scopeKey)
	if !ok {
		return compute()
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
			return cachedReleaseProjection{}, err
		}
		c.put(key, computed)
		return cachedReleaseProjection{
			snapshot:         cloneSnapshotForRelease(computed.snapshot),
			projectionDigest: computed.projectionDigest,
		}, nil
	})
	if err != nil {
		return cachedReleaseProjection{}, err
	}
	out := value.(cachedReleaseProjection)
	out.snapshot = cloneSnapshotForRelease(out.snapshot)
	return out, nil
}

func cloneSnapshotForRelease(in model.EdgeRouteIntentSnapshot) model.EdgeRouteIntentSnapshot {
	out := in
	out.TrafficRelease = nil
	if in.Routes != nil {
		out.Routes = make([]model.EdgeRouteIntent, len(in.Routes))
		for i, route := range in.Routes {
			cloned := route
			if route.Upstreams != nil {
				cloned.Upstreams = append([]model.EdgeRouteUpstream(nil), route.Upstreams...)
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
