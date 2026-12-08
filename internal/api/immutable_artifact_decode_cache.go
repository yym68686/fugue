package api

import (
	"crypto/sha256"
	"encoding/json"
	"slices"
	"strings"
	"sync"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
)

type cachedValidatedPlatformIntent struct {
	intent platformconfig.PlatformIntent
	digest string
}

type agentRoutePayload struct {
	Routes []platformconfig.CompiledRoute `json:"routes"`
	Policy platformconfig.PolicySnapshot  `json:"policy"`
}

var (
	validatedPlatformIntentCacheMu   sync.RWMutex
	validatedPlatformIntentCache     = map[string]cachedValidatedPlatformIntent{}
	validatedPlatformIntentCacheRing []string
	validatedPlatformIntentCacheNext int

	agentRoutePayloadCacheMu   sync.RWMutex
	agentRoutePayloadCache     = map[string]agentRoutePayload{}
	agentRoutePayloadCacheRing []string
	agentRoutePayloadCacheNext int

	globalDNSAdmissionOfflineCacheMu   sync.RWMutex
	globalDNSAdmissionOfflineCache     = map[[32]byte][]platformproducer.OfflineEdge{}
	globalDNSAdmissionOfflineCacheRing [][32]byte
	globalDNSAdmissionOfflineCacheNext int
)

const immutableDecodeCacheLimit = 32

func isVerifiedSHA256Hash(hash string) bool {
	return strings.HasPrefix(hash, "sha256:") && len(hash) == 71
}

// decodeValidatedPlatformIntentCached decodes, validates, and digests an
// already integrity-verified immutable PlatformIntent artifact. Callers receive
// a value copy whose top-level pointer/slice fields are not mutated except
// EdgeTopology (which is overwritten by the caller on its local copy).
func decodeValidatedPlatformIntentCached(input model.PlatformArtifact) (platformconfig.PlatformIntent, string, bool) {
	if isVerifiedSHA256Hash(input.ContentHash) {
		validatedPlatformIntentCacheMu.RLock()
		cached, hit := validatedPlatformIntentCache[input.ContentHash]
		validatedPlatformIntentCacheMu.RUnlock()
		if hit {
			return cached.intent, cached.digest, true
		}
	}
	raw, err := verifiedOrMarshalContentJSON(input)
	if err != nil {
		return platformconfig.PlatformIntent{}, "", false
	}
	var intent platformconfig.PlatformIntent
	if json.Unmarshal(raw, &intent) != nil || platformconfig.ValidatePlatformIntent(intent) != nil {
		return platformconfig.PlatformIntent{}, "", false
	}
	digest, err := platformconfig.Digest(intent)
	if err != nil {
		return platformconfig.PlatformIntent{}, "", false
	}
	if isVerifiedSHA256Hash(input.ContentHash) {
		validatedPlatformIntentCacheMu.Lock()
		if _, exists := validatedPlatformIntentCache[input.ContentHash]; !exists {
			if len(validatedPlatformIntentCacheRing) < immutableDecodeCacheLimit {
				validatedPlatformIntentCacheRing = append(validatedPlatformIntentCacheRing, input.ContentHash)
			} else {
				delete(validatedPlatformIntentCache, validatedPlatformIntentCacheRing[validatedPlatformIntentCacheNext])
				validatedPlatformIntentCacheRing[validatedPlatformIntentCacheNext] = input.ContentHash
				validatedPlatformIntentCacheNext = (validatedPlatformIntentCacheNext + 1) % immutableDecodeCacheLimit
			}
			validatedPlatformIntentCache[input.ContentHash] = cachedValidatedPlatformIntent{intent: intent, digest: digest}
		}
		validatedPlatformIntentCacheMu.Unlock()
	}
	return intent, digest, true
}

// decodeAgentRoutePayloadCached decodes the routes and policy sections of an
// already integrity-verified immutable route bundle artifact.
func decodeAgentRoutePayloadCached(route model.PlatformArtifact) (agentRoutePayload, bool) {
	if isVerifiedSHA256Hash(route.ContentHash) {
		agentRoutePayloadCacheMu.RLock()
		cached, hit := agentRoutePayloadCache[route.ContentHash]
		agentRoutePayloadCacheMu.RUnlock()
		if hit {
			return cached, true
		}
	}
	raw, err := verifiedOrMarshalContentJSON(route)
	if err != nil {
		return agentRoutePayload{}, false
	}
	var payload agentRoutePayload
	if json.Unmarshal(raw, &payload) != nil {
		return agentRoutePayload{}, false
	}
	if isVerifiedSHA256Hash(route.ContentHash) {
		agentRoutePayloadCacheMu.Lock()
		if _, exists := agentRoutePayloadCache[route.ContentHash]; !exists {
			if len(agentRoutePayloadCacheRing) < immutableDecodeCacheLimit {
				agentRoutePayloadCacheRing = append(agentRoutePayloadCacheRing, route.ContentHash)
			} else {
				delete(agentRoutePayloadCache, agentRoutePayloadCacheRing[agentRoutePayloadCacheNext])
				agentRoutePayloadCacheRing[agentRoutePayloadCacheNext] = route.ContentHash
				agentRoutePayloadCacheNext = (agentRoutePayloadCacheNext + 1) % immutableDecodeCacheLimit
			}
			agentRoutePayloadCache[route.ContentHash] = payload
		}
		agentRoutePayloadCacheMu.Unlock()
	}
	return payload, true
}

func globalDNSAdmissionOfflineKey(policy, input model.PlatformArtifact, staticID, staticDigest string) ([32]byte, bool) {
	if !isVerifiedSHA256Hash(policy.ContentHash) || !isVerifiedSHA256Hash(input.ContentHash) || !isVerifiedSHA256Hash(staticDigest) {
		return [32]byte{}, false
	}
	h := sha256.New()
	var buf [8]byte
	writeHashString(h, &buf, policy.ID)
	writeHashString(h, &buf, policy.ContentHash)
	writeHashString(h, &buf, input.ID)
	writeHashString(h, &buf, input.ContentHash)
	writeHashString(h, &buf, staticID)
	writeHashString(h, &buf, staticDigest)
	var key [32]byte
	h.Sum(key[:0])
	return key, true
}

func lookupGlobalDNSAdmissionOfflineEdges(key [32]byte) ([]platformproducer.OfflineEdge, bool) {
	globalDNSAdmissionOfflineCacheMu.RLock()
	edges, ok := globalDNSAdmissionOfflineCache[key]
	globalDNSAdmissionOfflineCacheMu.RUnlock()
	if !ok {
		return nil, false
	}
	return slices.Clone(edges), true
}

func storeGlobalDNSAdmissionOfflineEdges(key [32]byte, edges []platformproducer.OfflineEdge) {
	cloned := slices.Clone(edges)
	globalDNSAdmissionOfflineCacheMu.Lock()
	defer globalDNSAdmissionOfflineCacheMu.Unlock()
	if _, exists := globalDNSAdmissionOfflineCache[key]; exists {
		return
	}
	if len(globalDNSAdmissionOfflineCacheRing) < immutableDecodeCacheLimit {
		globalDNSAdmissionOfflineCacheRing = append(globalDNSAdmissionOfflineCacheRing, key)
	} else {
		delete(globalDNSAdmissionOfflineCache, globalDNSAdmissionOfflineCacheRing[globalDNSAdmissionOfflineCacheNext])
		globalDNSAdmissionOfflineCacheRing[globalDNSAdmissionOfflineCacheNext] = key
		globalDNSAdmissionOfflineCacheNext = (globalDNSAdmissionOfflineCacheNext + 1) % immutableDecodeCacheLimit
	}
	globalDNSAdmissionOfflineCache[key] = cloned
}
