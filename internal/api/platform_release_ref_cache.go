package api

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"sync"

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
	childEnvs := make([][]byte, 0, len(ids))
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
			envCopy := child
			envCopy.Content = nil
			envRaw, err := json.Marshal(envCopy)
			if err != nil {
				canCache = false
				continue
			}
			childFPs = append(childFPs, fp)
			childEnvs = append(childEnvs, envRaw)
		}
	}
	var key [32]byte
	if canCache {
		parentCopy := artifact
		parentCopy.Content = nil
		parentEnv, err := json.Marshal(parentCopy)
		if err != nil {
			canCache = false
		} else {
			h := sha256.New()
			_, _ = h.Write([]byte("fugue-release-set-refs/v1\x00"))
			var buf [8]byte
			writePart := func(raw []byte) {
				binary.LittleEndian.PutUint64(buf[:], uint64(len(raw)))
				_, _ = h.Write(buf[:])
				_, _ = h.Write(raw)
			}
			writePart(parentFP[:])
			writePart(parentEnv)
			for i := range orderedIDs {
				writePart([]byte(orderedIDs[i]))
				writePart(childFPs[i][:])
				writePart(childEnvs[i])
			}
			h.Sum(key[:0])
			if cached, ok := releaseSetReferenceValidations.get(key); ok {
				return cached
			}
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
