package api

import (
	"crypto/sha256"
	"encoding/binary"
	"hash"
	"io"
	"sort"
	"sync"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformsafety"
)

// releaseSetReferenceValidationCache memoizes only successful deterministic
// ValidateReleaseSetReferences outcomes keyed by actual parent+child content
// fingerprints and envelopes. Every call still reads the parent and every
// referenced child through the caller's readArtifact callback (preserving
// fresh read semantics and missing/corrupted child detection); only the
// repeated policy-tree walk and cohort/lineage re-validation on unchanged
// immutable artifacts is skipped on cache hits.
var releaseSetReferenceValidations = newReleaseSetRefCache(256)

type releaseSetRefCache struct {
	mu      sync.RWMutex
	entries map[[32]byte]model.PlatformArtifactValidationResult
	ring    [][32]byte
	next    int
	limit   int
}

func newReleaseSetRefCache(limit int) *releaseSetRefCache {
	return &releaseSetRefCache{
		entries: make(map[[32]byte]model.PlatformArtifactValidationResult, limit),
		limit:   limit,
	}
}

func (c *releaseSetRefCache) get(key [32]byte) (model.PlatformArtifactValidationResult, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	res, ok := c.entries[key]
	return res, ok
}

func (c *releaseSetRefCache) put(key [32]byte, res model.PlatformArtifactValidationResult) {
	if c.limit <= 0 || !res.Pass {
		return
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
	c.entries[key] = res
}

func writeHashBytes(h hash.Hash, buf *[8]byte, b []byte) {
	binary.LittleEndian.PutUint64(buf[:], uint64(len(b)))
	_, _ = h.Write(buf[:])
	_, _ = h.Write(b)
}

func writeHashString(h hash.Hash, buf *[8]byte, s string) {
	binary.LittleEndian.PutUint64(buf[:], uint64(len(s)))
	_, _ = h.Write(buf[:])
	_, _ = io.WriteString(h, s)
}

func writeHashInt64(h hash.Hash, buf *[8]byte, v int64) {
	binary.LittleEndian.PutUint64(buf[:], uint64(v))
	_, _ = h.Write(buf[:])
}

func writeHashTime(h hash.Hash, buf *[8]byte, t time.Time) {
	if t.IsZero() {
		writeHashInt64(h, buf, 0)
		writeHashInt64(h, buf, -1)
		return
	}
	u := t.UTC()
	writeHashInt64(h, buf, u.Unix())
	writeHashInt64(h, buf, int64(u.Nanosecond()))
}

func writeHashStringMap(h hash.Hash, buf *[8]byte, m map[string]string) {
	writeHashInt64(h, buf, int64(len(m)))
	if len(m) == 0 {
		return
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		writeHashString(h, buf, k)
		writeHashString(h, buf, m[k])
	}
}

func writePlatformArtifactEnvelopeHash(h hash.Hash, buf *[8]byte, a model.PlatformArtifact) {
	writeHashString(h, buf, a.ID)
	writeHashString(h, buf, a.ArtifactKind)
	writeHashString(h, buf, a.Scope.ScopeType)
	writeHashString(h, buf, a.Scope.Key)
	writeHashString(h, buf, a.Scope.TenantID)
	writeHashString(h, buf, a.Scope.ProjectID)
	writeHashString(h, buf, a.Scope.AppID)
	writeHashString(h, buf, a.Scope.Hostname)
	writeHashString(h, buf, a.Scope.EdgeGroupID)
	writeHashString(h, buf, a.Scope.EdgeID)
	writeHashString(h, buf, a.Scope.NodeID)
	writeHashString(h, buf, a.Scope.Region)
	writeHashString(h, buf, a.Scope.Country)
	writeHashString(h, buf, a.Scope.TrafficClass)
	writeHashString(h, buf, a.ScopeKey)
	writeHashString(h, buf, a.SchemaVersion)
	writeHashString(h, buf, a.Generation)
	writeHashInt64(h, buf, a.GenerationSequence)
	writeHashString(h, buf, a.Status)
	writeHashString(h, buf, a.ContentHash)
	writeHashInt64(h, buf, int64(len(a.ValidationResults)))
	for _, vr := range a.ValidationResults {
		writeHashString(h, buf, vr.Name)
		if vr.Pass {
			writeHashInt64(h, buf, 1)
		} else {
			writeHashInt64(h, buf, 0)
		}
		writeHashString(h, buf, vr.Severity)
		writeHashString(h, buf, vr.Message)
		writeHashStringMap(h, buf, vr.Evidence)
	}
	writeHashString(h, buf, a.CompatibilityFloor)
	writeHashStringMap(h, buf, a.Metadata)
	writeHashString(h, buf, a.CreatedByType)
	writeHashString(h, buf, a.CreatedByID)
	writeHashString(h, buf, a.Provenance.Issuer)
	writeHashString(h, buf, a.Provenance.KeyID)
	writeHashString(h, buf, a.Provenance.Algorithm)
	writeHashString(h, buf, a.Provenance.Signature)
	writeHashTime(h, buf, a.Provenance.SignedAt)
	writeHashTime(h, buf, a.CreatedAt)
	writeHashTime(h, buf, a.UpdatedAt)
}

func validateReleaseSetReferencesCached(artifact model.PlatformArtifact, readArtifact func(string) (model.PlatformArtifact, error)) model.PlatformArtifactValidationResult {
	ids, idsOK := artifact.Content["artifact_ids"].([]any)
	kinds, kindsOK := artifact.Content["artifact_kinds"].([]any)
	if !idsOK || !kindsOK || len(ids) == 0 || len(ids) != len(kinds) {
		return platformconfig.ValidateReleaseSetReferences(artifact, readArtifact)
	}
	parentFP, parentOK := platformsafety.FingerprintArtifactContent(artifact.Content)
	if !parentOK {
		return platformconfig.ValidateReleaseSetReferences(artifact, readArtifact)
	}
	children := make(map[string]model.PlatformArtifact, len(ids))
	orderedIDs := make([]string, 0, len(ids))
	childFPs := make([][32]byte, 0, len(ids))
	canCache := true
	for _, rawID := range ids {
		id, ok := rawID.(string)
		if !ok || id == "" {
			return platformconfig.ValidateReleaseSetReferences(artifact, readArtifact)
		}
		if _, dup := children[id]; dup {
			return platformconfig.ValidateReleaseSetReferences(artifact, readArtifact)
		}
		child, err := readArtifact(id)
		if err != nil {
			// Fall back with a reader that preserves the exact read error without double-reading.
			return platformconfig.ValidateReleaseSetReferences(artifact, func(reqID string) (model.PlatformArtifact, error) {
				if c, ok := children[reqID]; ok {
					return c, nil
				}
				if reqID == id {
					return model.PlatformArtifact{}, err
				}
				return readArtifact(reqID)
			})
		}
		children[id] = child
		orderedIDs = append(orderedIDs, id)
		if canCache {
			fp, ok := platformsafety.FingerprintArtifactContent(child.Content)
			if !ok {
				canCache = false
				continue
			}
			childFPs = append(childFPs, fp)
		}
	}
	var key [32]byte
	if canCache {
		h := sha256.New()
		_, _ = h.Write([]byte("fugue-release-set-refs/v2\x00"))
		var buf [8]byte
		writeHashBytes(h, &buf, parentFP[:])
		writePlatformArtifactEnvelopeHash(h, &buf, artifact)
		for i, id := range orderedIDs {
			writeHashString(h, &buf, id)
			writeHashBytes(h, &buf, childFPs[i][:])
			writePlatformArtifactEnvelopeHash(h, &buf, children[id])
		}
		h.Sum(key[:0])
		if cached, ok := releaseSetReferenceValidations.get(key); ok {
			return cached
		}
	}
	// Reuse the already-read children so readArtifact is called exactly once per ID.
	res := platformconfig.ValidateReleaseSetReferences(artifact, func(reqID string) (model.PlatformArtifact, error) {
		if c, ok := children[reqID]; ok {
			return c, nil
		}
		return readArtifact(reqID)
	})
	if canCache && res.Pass {
		releaseSetReferenceValidations.put(key, res)
	}
	return res
}
