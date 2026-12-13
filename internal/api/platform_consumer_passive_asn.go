package api

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"time"

	"fugue/internal/api/internal/passiveobservation"
	"fugue/internal/auth"
	"fugue/internal/edgequality"
	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/passiveasn"
	"fugue/internal/passiveasn/checkpoint"
	"fugue/internal/platformconfig"
	"fugue/internal/platformcontrol"
	"fugue/internal/platformsafety"
)

func (s *Server) handleGetPlatformConsumerPassiveASN(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "private, no-store")
	claims, ok := auth.PlatformComponentIdentityFromContext(r.Context())
	if !ok || passiveASNDNSPodUID(claims) == "" {
		httpx.WriteError(w, http.StatusForbidden, "Kubernetes-bound DNS consumer identity required")
		return
	}
	ids := r.URL.Query()["expected_consumer_set_id"]
	if len(ids) != 1 || ids[0] == "" || strings.TrimSpace(ids[0]) != ids[0] || r.PathValue("artifact_id") == "" {
		httpx.WriteError(w, http.StatusBadRequest, "exact DNS artifact and expected set required")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
	defer cancel()
	loadArtifact := s.store.NewPlatformArtifactReadOnlySession()
	read := newConsumerArtifactReader(loadArtifact)
	items, err := s.resolvePlatformConsumerAssignmentsWithReaderContext(ctx, claims, read)
	if err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, "passive ASN assignment unavailable")
		return
	}
	var selected *consumerArtifactLookup
	for j := range items {
		item := &items[j]
		if item.Artifact.ID == r.PathValue("artifact_id") && item.Assignment.ExpectedConsumerSetID == ids[0] &&
			item.Artifact.ArtifactKind == model.PlatformArtifactKindDNSAnswerBundle && item.Release.ReleaseChannel == model.PlatformArtifactReleaseChannelFull {
			set, err := s.store.GetPlatformExpectedConsumerSet(item.Assignment.ExpectedConsumerSetID)
			if err != nil {
				httpx.WriteError(w, http.StatusServiceUnavailable, "DNS expected consumer set unavailable")
				return
			}
			cohort, member := passiveASNExpectedCohort(set, claims)
			if !member {
				break
			}
			found, err := s.consumerAssignmentIsSelected(*item, cohort, read)
			if err != nil {
				httpx.WriteError(w, http.StatusServiceUnavailable, "DNS serving selection unavailable")
				return
			}
			if found {
				selected = item
			}
			break
		}
	}
	if selected == nil || !platformsafety.EvaluateArtifactIntegrity(selected.Artifact, s.bundleKeyring()).Pass || !passiveASNAuthorized(selected.Artifact) {
		httpx.WriteError(w, http.StatusNotFound, "passive ASN not authorized for this assignment")
		return
	}
	now := time.Now().UTC()
	publication, ok := s.makePassiveASNPublication(ctx, selected.Assignment, claims, now)
	if !ok {
		httpx.WriteError(w, http.StatusServiceUnavailable, "fresh passive ASN mapping unavailable")
		return
	}
	if err := s.checkConsumerInputReadsWithLoader(ctx, claims, []consumerArtifactLookup{*selected}, read, true, loadArtifact); err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, "DNS observation assignment changed")
		return
	}
	raw, err := s.marshalSignedPassiveASNPublication(publication)
	if err != nil || len(raw) > 4<<20 {
		httpx.WriteError(w, http.StatusServiceUnavailable, "passive ASN signature unavailable")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(raw)
}

func passiveASNDNSPodUID(claims platformcontrol.PlatformComponentIdentityClaims) string {
	if claims.Component != model.PlatformConsumerComponentDNSServer || claims.NodeID == "" ||
		!slices.Contains(claims.ArtifactKinds, model.PlatformArtifactKindDNSAnswerBundle) {
		return ""
	}
	scope := "global"
	if claims.AuthorityID != "" {
		scope = platformconfig.AuthorityCellScope(claims.AuthorityID)
	}
	id := strings.Split(claims.CredentialID, ":")
	if claims.ScopeKey != scope || len(id) != 4 || id[0] != "kubernetes" || id[1] == "" || id[2] == "" {
		return ""
	}
	return id[3]
}

func passiveASNExpectedCohort(set model.PlatformExpectedConsumerSet, claims platformcontrol.PlatformComponentIdentityClaims) (string, bool) {
	if set.ScopeKey != claims.ScopeKey || set.ArtifactKind != model.PlatformArtifactKindDNSAnswerBundle {
		return "", false
	}
	for _, member := range set.Consumers {
		if member.ScopeKey == claims.ScopeKey && member.ArtifactKind == set.ArtifactKind &&
			platformcontrol.ExpectedConsumerIdentityMatches(member, claims) {
			return member.Cohort, true
		}
	}
	return "", false
}

const passiveASNAuthorizedCacheLimit = 128

var passiveASNAuthorizedCache struct {
	mu      sync.RWMutex
	entries map[string]bool
	order   []string
}

func passiveASNAuthorized(artifact model.PlatformArtifact) bool {
	cacheKey := strings.TrimSpace(artifact.ContentHash)
	if cacheKey != "" {
		passiveASNAuthorizedCache.mu.RLock()
		ok, found := passiveASNAuthorizedCache.entries[cacheKey]
		passiveASNAuthorizedCache.mu.RUnlock()
		if found {
			return ok
		}
	}
	raw, err := json.Marshal(artifact.Content["policy"])
	var p platformconfig.PolicySnapshot
	authorized := err == nil && json.Unmarshal(raw, &p) == nil &&
		p.DNSQueryPolicy != nil && p.DNSQueryPolicy.DynamicQuality != nil &&
		platformconfig.ValidateDNSQueryPolicy(p.DNSQueryPolicy) == nil &&
		p.DNSQueryPolicy.DynamicQuality.Mode == "all_dynamic"
	if cacheKey != "" {
		passiveASNAuthorizedCache.mu.Lock()
		if passiveASNAuthorizedCache.entries == nil {
			passiveASNAuthorizedCache.entries = make(map[string]bool, passiveASNAuthorizedCacheLimit)
		}
		if _, exists := passiveASNAuthorizedCache.entries[cacheKey]; !exists {
			if len(passiveASNAuthorizedCache.order) >= passiveASNAuthorizedCacheLimit {
				delete(passiveASNAuthorizedCache.entries, passiveASNAuthorizedCache.order[0])
				passiveASNAuthorizedCache.order = passiveASNAuthorizedCache.order[1:]
			}
			passiveASNAuthorizedCache.entries[cacheKey] = authorized
			passiveASNAuthorizedCache.order = append(passiveASNAuthorizedCache.order, cacheKey)
		}
		passiveASNAuthorizedCache.mu.Unlock()
	}
	return authorized
}

func (s *Server) makePassiveASNPublication(ctx context.Context, a model.PlatformConsumerAssignment, claims platformcontrol.PlatformComponentIdentityClaims, now time.Time) (passiveasn.Publication, bool) {
	p := passiveasn.Publication{Mode: "shadow", DNSArtifactID: a.ArtifactID, DNSDigest: a.ContentHash, ReleaseSetID: a.ReleaseSetID,
		ConsumerSetID: a.ExpectedConsumerSetID, FencingToken: a.FencingToken, NodeID: claims.NodeID}
	resolvers, ok := s.passiveASN.Resolvers()
	if !ok || now.Sub(resolvers.PublishedAt) > 8*24*time.Hour {
		return p, false
	}
	raw, err := s.store.ReadPassiveASNCheckpoint(ctx)
	var cp passiveASNCheckpoint
	if err != nil || len(raw) > 4<<20 || json.Unmarshal(raw, &cp) != nil || cp.ObservedAt.IsZero() ||
		cp.ObservedAt.After(now) || now.Sub(cp.ObservedAt) >= passiveasn.PublicationTTL {
		return p, false
	}
	if cp.ForwardingAt.After(now) {
		return p, false
	}
	bindPassiveCheckpoint(&p, cp)
	p.Resolvers, p.ResolverSourceAt = resolvers.Prefixes, resolvers.PublishedAt
	p.ExpiresAt = minPassiveASNTime(p.ExpiresAt, resolvers.PublishedAt.Add(8*24*time.Hour))
	policies, err := s.passiveASNSignedMappings(ctx)
	if err != nil || len(policies) == 0 {
		return p, false
	}
	if passiveASNServingReady(cp.DNSProofs, policies, a, claims) &&
		s.inspectDNSBackend(ctx, claims, platformcontrol.PlatformConsumerHeartbeatEnvelope{}, nil) == http.StatusOK {
		p.Mode = "active"
	}
	lookup, _, err := passiveobservation.BuildResolver(policies)
	if err != nil {
		return p, false
	}
	if cp.Mapping == "ripe-ris-v1" {
		mapping, sourceAt := s.passiveASN.Mapping()
		for _, policy := range policies {
			if len(policy.Rules) != 0 {
				return p, false
			}
		}
		if mapping == nil || now.Sub(sourceAt) > passiveasn.MaxSourceAge {
			return p, false
		}
		lookup = mapping
		p.ExpiresAt = minPassiveASNTime(p.ExpiresAt, sourceAt.Add(passiveasn.MaxSourceAge))
	} else if digest, err := platformconfig.Digest(policies); err != nil || digest != cp.Mapping {
		return p, false
	}
	added := map[netip.Prefix]uint32{}
	add := func(prefix netip.Prefix, asn uint32) bool {
		if existing := added[prefix]; existing != 0 {
			return existing == asn
		}
		if len(added) >= passiveasn.MaxBindings || asn == 0 || lookup(prefix) != asn {
			return false
		}
		added[prefix] = asn
		return true
	}
	// Keep provenance of the last good comparison before admitting extra
	// current sample prefixes. A capacity cap preserves stable selection.
	pairs := make([]edgequality.PassiveASNComparison, 0, len(cp.Comparisons))
	for _, pair := range cp.Comparisons {
		pairs = append(pairs, pair)
	}
	slices.SortFunc(pairs, func(a, b edgequality.PassiveASNComparison) int { return strings.Compare(a.Key(), b.Key()) })
	for _, pair := range pairs {
		if !checkpoint.MatchesMapping(pair, lookup) {
			continue
		}
		valid := true
		for _, prefix := range pair.Prefixes {
			valid = add(prefix, pair.ASN) && valid
		}
		if valid {
			p.Pairs = append(p.Pairs, pair)
		}
	}
	for _, cohort := range cp.Cohorts {
		add(cohort.Prefix, cohort.ASN)
	}
	for prefix, asn := range added {
		p.Bindings = append(p.Bindings, passiveasn.Binding{Prefix: prefix, ASN: asn})
	}
	slices.SortFunc(p.Bindings, func(a, b passiveasn.Binding) int { return a.Prefix.Addr().Compare(b.Prefix.Addr()) })
	return p, p.ExpiresAt.After(now)
}

func bindPassiveCheckpoint(publication *passiveasn.Publication, state passiveASNCheckpoint) {
	publication.ObservedAt = state.ObservedAt
	if state.ForwardingAt.After(state.ObservedAt) {
		publication.ObservedAt = state.ForwardingAt
	}
	publication.ExpiresAt = state.ObservedAt.Add(passiveasn.PublicationTTL)
	publication.ExplorationHolds = state.ExplorationHolds
	publication.ForwardingFailures = state.ForwardingFailures
	publication.CohortExploration = state.CohortExploration
}

func minPassiveASNTime(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}

func passiveASNServingReady(proofs map[string]passiveASNDNSProof, policies []platformconfig.DNSClientPolicy, a model.PlatformConsumerAssignment, claims platformcontrol.PlatformComponentIdentityClaims) bool {
	// Verify the wire path on each current public authority before admitting
	// active mode. Classification is a per-query prerequisite for changing the
	// answer, not a fleet admission prerequisite that depends on traffic mix.
	if len(policies) < 2 || len(policies) != len(proofs) {
		return false
	}
	seen := make(map[string]bool, len(policies))
	for _, policy := range policies {
		proof := proofs[policy.NodeID]
		if !proof.WireVerified || proof.Process == "" || proof.PodUID == "" || proof.ScopeKey == "" ||
			proof.Publication.ArtifactID == "" || proof.Publication.Digest == "" || proof.Publication.ReleaseSetID == "" ||
			proof.Publication.ReleaseChannel != model.PlatformArtifactReleaseChannelFull ||
			(proof.ScopeKey == "global") != (claims.ScopeKey == "global") || seen[policy.NodeID] {
			return false
		}
		seen[policy.NodeID] = true
	}
	proof := proofs[claims.NodeID]
	current := proof.Publication
	return seen[claims.NodeID] && proof.ScopeKey == claims.ScopeKey && proof.PodUID == passiveASNDNSPodUID(claims) &&
		current.ArtifactID == a.ArtifactID && current.Digest == a.ContentHash &&
		current.ReleaseSetID == a.ReleaseSetID && current.FencingToken == a.FencingToken
}

const passiveASNSignedCacheLimit = 32

var passiveASNSignedCache struct {
	mu      sync.RWMutex
	entries map[[32]byte][]byte
	order   [][32]byte
}

func (s *Server) marshalSignedPassiveASNPublication(publication passiveasn.Publication) ([]byte, error) {
	keyring := s.bundleKeyring()
	pubRaw, err := json.Marshal(publication)
	if err != nil {
		return nil, err
	}
	h := sha256.New()
	_, _ = h.Write([]byte("passive-asn-signed/v1\x00"))
	_, _ = h.Write([]byte(keyring.PrimaryKeyID))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(keyring.PrimaryKey))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(keyring.PreviousKeyID))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(keyring.PreviousKey))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write(pubRaw)
	var key [32]byte
	h.Sum(key[:0])

	passiveASNSignedCache.mu.RLock()
	cached, ok := passiveASNSignedCache.entries[key]
	passiveASNSignedCache.mu.RUnlock()
	if ok {
		return cached, nil
	}

	signed, err := passiveasn.Sign(publication, keyring)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(signed)
	if err != nil {
		return nil, err
	}
	if len(raw) <= 4<<20 {
		passiveASNSignedCache.mu.Lock()
		if passiveASNSignedCache.entries == nil {
			passiveASNSignedCache.entries = make(map[[32]byte][]byte, passiveASNSignedCacheLimit)
		}
		if _, exists := passiveASNSignedCache.entries[key]; !exists {
			if len(passiveASNSignedCache.order) >= passiveASNSignedCacheLimit {
				delete(passiveASNSignedCache.entries, passiveASNSignedCache.order[0])
				passiveASNSignedCache.order = passiveASNSignedCache.order[1:]
			}
			passiveASNSignedCache.entries[key] = raw
			passiveASNSignedCache.order = append(passiveASNSignedCache.order, key)
		}
		passiveASNSignedCache.mu.Unlock()
	}
	return raw, nil
}
