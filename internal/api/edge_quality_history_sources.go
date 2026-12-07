package api

import (
	"context"
	"reflect"
	"sync"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformsafety"
	"fugue/internal/store"
)

// Migration fallback only: inspect a bounded recent verified history when a
// serving publication has already discarded its raw comparison. Never search
// arbitrary artifacts, restore cold storage, or borrow an old serving lease.
// Once carried forward, the independent audit field avoids this search.
func (s *Server) preparePriorQualityHistory(ctx context.Context, p *historicalQualityPreparation, requested map[string]bool, remaining *int) {
	missing := map[string]bool{}
	for _, summary := range p.input.Omitted {
		key := summary.NodeID + "\x00" + summary.Hostname
		if summary.Type == "A" && (len(requested) == 0 || requested[key]) {
			missing[key] = true
		}
	}
	for key, facts := range p.facts {
		missing[key] = true
		for _, fact := range facts {
			if len(retainedPhysicalHistory(fact.fact, nil)) > 0 {
				delete(missing, key)
				break
			}
		}
	}
	if len(missing) == 0 || *remaining <= 0 {
		return
	}
	// This optional migration cannot consume the main preparation's entire
	// deadline or repeatedly stall a normal live refresh on unavailable history.
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	history, err := s.store.ListPlatformLKGHistory(model.PlatformArtifactKindReleaseSet, p.source.parent.ScopeKey, 8)
	if err != nil {
		return
	}
	for _, lkg := range history {
		if ctx.Err() != nil || len(missing) == 0 || *remaining <= 0 {
			return
		}
		if lkg.ArtifactID == p.source.parent.ID || lkg.UpdatedAt.After(p.source.lkg.UpdatedAt) {
			continue
		}
		parent, err := s.store.GetPlatformArtifactReadOnlyContext(ctx, lkg.ArtifactID)
		if err != nil || parent.ScopeKey != p.source.parent.ScopeKey || parent.ArtifactKind != model.PlatformArtifactKindReleaseSet ||
			s.store.VerifyPlatformArtifactIntegrity(parent) != nil || lkg.SnapshotProvenance.SignedAt.IsZero() ||
			lkg.SnapshotProvenance.SignedAt.After(time.Now()) ||
			!platformsafety.EvaluatePlatformLKGSnapshot(lkg, parent, s.bundleKeyring(), lkg.SnapshotProvenance.SignedAt).Pass {
			continue
		}
		release, err := s.store.GetPlatformArtifactRelease(lkg.VerifiedByReleaseID)
		if err != nil || release.ArtifactID != parent.ID || release.Generation != parent.Generation || release.ScopeKey != parent.ScopeKey ||
			release.ArtifactKind != parent.ArtifactKind || release.ReleaseChannel != model.PlatformArtifactReleaseChannelFull ||
			release.VerificationState != model.PlatformArtifactVerificationStateVerified || release.VerifiedLKGGeneration != parent.Generation ||
			release.VerifiedAt == nil || release.VerifiedAt.After(time.Now()) ||
			(release.Status != model.PlatformArtifactReleaseStatusActive && release.Status != model.PlatformArtifactReleaseStatusSuperseded) {
			continue
		}
		// Pin the CURRENT positive authority separately from the historical
		// immutable source. Expired history can explain an order, never serve it.
		if s.store.CheckPlatformInputRead(ctx, []store.PlatformInputReadSelection{
			{ArtifactID: p.source.parent.ID, ContentHash: p.source.parent.ContentHash, ReleaseID: p.source.release.ID,
				LKGKind: p.source.lkg.ArtifactKind, LKGScope: p.source.lkg.ScopeKey, LKG: &p.source.lkg},
			{ArtifactID: parent.ID, ContentHash: parent.ContentHash, ReleaseID: release.ID, OriginalInput: qualityHistoryNeedsOriginal(parent)},
		}) != nil {
			continue
		}
		digest, err := originalQualityInputDigest(parent)
		if err != nil {
			continue
		}
		indexed, ok := s.loadPriorQualityHistoryIndex(ctx, parent, digest, missing, remaining)
		if !ok || !s.qualityInputSourceUnchanged(ctx, p.source) {
			continue
		}
		for key := range missing {
			for _, fact := range indexed.replayable[key] {
				if *remaining <= 0 {
					break
				}
				size := len(fact.PhysicalEvidence) + len(fact.RetainedPhysicalEvidence)
				if size > *remaining {
					continue
				}
				*remaining -= size
				p.facts[key] = append(p.facts[key], historicalQualityFact{fact: fact, artifactID: parent.ID, inputDigest: digest,
					priorSource: &qualityInputSource{parent: parent, lkg: lkg, release: release}})
			}
		}
	}
}

func (s *Server) historicalQualityFactUnchanged(ctx context.Context, fact historicalQualityFact) bool {
	if ctx.Err() != nil {
		return false
	}
	if fact.priorSource == nil {
		return true // Current source is independently rechecked by the caller.
	}
	source := fact.priorSource
	parent, err := s.store.GetPlatformArtifactReadOnlyContext(ctx, source.parent.ID)
	if err != nil || !reflect.DeepEqual(parent, source.parent) {
		return false
	}
	release, err := s.store.GetPlatformArtifactRelease(source.release.ID)
	return err == nil && reflect.DeepEqual(release, source.release) && ctx.Err() == nil
}

const priorQualityHistoryIndexCacheLimit = 32

type priorQualityHistoryIndexKey struct {
	digest           string
	intentGeneration string
	policyGeneration string
}

type priorQualityHistoryIndex struct {
	replayable map[string][]platformconfig.DNSSelectionObservation
}

var priorQualityHistoryIndexCache struct {
	mu      sync.RWMutex
	entries map[priorQualityHistoryIndexKey]*priorQualityHistoryIndex
	order   []priorQualityHistoryIndexKey
}

func lookupPriorQualityHistoryIndex(key priorQualityHistoryIndexKey) (*priorQualityHistoryIndex, bool) {
	priorQualityHistoryIndexCache.mu.RLock()
	entry, ok := priorQualityHistoryIndexCache.entries[key]
	priorQualityHistoryIndexCache.mu.RUnlock()
	return entry, ok
}

func storePriorQualityHistoryIndex(key priorQualityHistoryIndexKey, entry *priorQualityHistoryIndex) {
	priorQualityHistoryIndexCache.mu.Lock()
	defer priorQualityHistoryIndexCache.mu.Unlock()
	if priorQualityHistoryIndexCache.entries == nil {
		priorQualityHistoryIndexCache.entries = make(map[priorQualityHistoryIndexKey]*priorQualityHistoryIndex, priorQualityHistoryIndexCacheLimit)
	}
	if _, exists := priorQualityHistoryIndexCache.entries[key]; exists {
		return
	}
	if len(priorQualityHistoryIndexCache.order) >= priorQualityHistoryIndexCacheLimit {
		delete(priorQualityHistoryIndexCache.entries, priorQualityHistoryIndexCache.order[0])
		priorQualityHistoryIndexCache.order = priorQualityHistoryIndexCache.order[1:]
	}
	priorQualityHistoryIndexCache.entries[key] = entry
	priorQualityHistoryIndexCache.order = append(priorQualityHistoryIndexCache.order, key)
}

func evictPriorQualityHistoryIndex(key priorQualityHistoryIndexKey) {
	priorQualityHistoryIndexCache.mu.Lock()
	defer priorQualityHistoryIndexCache.mu.Unlock()
	if _, exists := priorQualityHistoryIndexCache.entries[key]; !exists {
		return
	}
	delete(priorQualityHistoryIndexCache.entries, key)
	for i, k := range priorQualityHistoryIndexCache.order {
		if k == key {
			priorQualityHistoryIndexCache.order = append(priorQualityHistoryIndexCache.order[:i], priorQualityHistoryIndexCache.order[i+1:]...)
			break
		}
	}
}

func (s *Server) loadPriorQualityHistoryIndex(ctx context.Context, parent model.PlatformArtifact, digest string, missing map[string]bool, remaining *int) (*priorQualityHistoryIndex, bool) {
	if digest == "" {
		return nil, false
	}
	key := priorQualityHistoryIndexKey{
		digest:           digest,
		intentGeneration: parent.Metadata["intent_generation"],
		policyGeneration: parent.Metadata["policy_generation"],
	}
	if cached, ok := lookupPriorQualityHistoryIndex(key); ok {
		if err := s.store.CheckPlatformQualityEvidenceAvailable(ctx, parent); err != nil {
			evictPriorQualityHistoryIndex(key)
			return nil, false
		}
		return cached, true
	}
	// Build a complete, compact replayable-only index for this immutable digest.
	// Non-replayable (e.g. learning-only) entries are discarded so the cache holds
	// only verified historical comparisons or an empty negative marker.
	scanBudget := historicalQualityBatchEvidenceBytes
	input, err := s.store.GetPlatformArtifactQualityInputContext(ctx, parent, boundedHistoricalQualitySelector(nil, &scanBudget))
	if err != nil || input.IntentGeneration != key.intentGeneration || input.PolicyGeneration != key.policyGeneration {
		return nil, false
	}
	index := &priorQualityHistoryIndex{}
	for _, fact := range input.DNSSelections {
		if len(retainedPhysicalHistory(fact, nil)) == 0 {
			continue
		}
		if index.replayable == nil {
			index.replayable = map[string][]platformconfig.DNSSelectionObservation{}
		}
		factKey := fact.NodeID + "\x00" + fact.Hostname
		index.replayable[factKey] = append(index.replayable[factKey], fact)
	}
	// Only memoize complete scans; if any Type=="A" evidence was omitted due to
	// budget, keep the result request-local instead of caching a partial index.
	complete := true
	for _, omitted := range input.Omitted {
		if omitted.Type == "A" && (omitted.HasEvidence && omitted.HasSelection || omitted.HasRetainedEvidence) {
			complete = false
			break
		}
	}
	if complete {
		storePriorQualityHistoryIndex(key, index)
	}
	_ = missing
	_ = remaining
	return index, true
}
