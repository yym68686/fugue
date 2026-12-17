package routeartifact

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"sync"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformsafety"

	"golang.org/x/sync/singleflight"
)

// Cache only the pure deterministic ReleaseSet+child route projection and its
// projection digest. Artifact integrity, signing keys, active release selection,
// fencing tokens, gray canary resolution and expected consumer membership are
// always verified fresh on every ProjectRelease call.
var sharedReleaseProjector = ReleaseProjector{limit: 64}

type cachedReleaseProjection struct {
	snapshot         model.EdgeRouteIntentSnapshot
	projectionDigest string
}

// ReleaseProjector caches the verified immutable transformation. Its zero
// value remembers one publication for a single consumer. A rollback or a
// concurrent older observation can only cause recomputation. Selection,
// signatures, expiry and fencing are always checked by ProjectRelease.
type ReleaseProjector struct {
	mu      sync.RWMutex
	entries map[[32]byte]cachedReleaseProjection
	ring    [][32]byte
	next    int
	limit   int
	flights singleflight.Group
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

func (c *ReleaseProjector) get(key [32]byte) (cachedReleaseProjection, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	entry, ok := c.entries[key]
	return entry, ok
}

// put takes ownership of the projection. Both the cache and the flight
// hold the same immutable value. Only the caller receives a mutable copy.
func (c *ReleaseProjector) put(key [32]byte, entry cachedReleaseProjection) {
	c.mu.Lock()
	defer c.mu.Unlock()
	limit := max(1, c.limit)
	if c.entries == nil {
		c.entries = make(map[[32]byte]cachedReleaseProjection, limit)
	}
	if _, exists := c.entries[key]; exists {
		return
	}
	if len(c.ring) < limit {
		c.ring = append(c.ring, key)
	} else {
		delete(c.entries, c.ring[c.next])
		c.ring[c.next] = key
		c.next = (c.next + 1) % limit
	}
	c.entries[key] = entry
}

func (c *ReleaseProjector) load(parent, child model.PlatformArtifact, scopeKey string, compute func() (cachedReleaseProjection, error)) (cachedReleaseProjection, error) {
	if c == nil {
		return compute()
	}
	key, ok := releaseProjectionCacheKey(parent, child, scopeKey)
	if !ok {
		return compute()
	}
	if cached, found := c.get(key); found {
		cached.snapshot = platformconfig.CloneRouteProjection(cached.snapshot)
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
		return computed, nil
	})
	if err != nil {
		return cachedReleaseProjection{}, err
	}
	out := value.(cachedReleaseProjection)
	out.snapshot = platformconfig.CloneRouteProjection(out.snapshot)
	return out, nil
}
