package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"strings"
	"sync"
	"time"

	"fugue/internal/edgequality"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
)

// Carry audit history even when the subsequent fresh capture fails and the
// publisher uses availability-only order. This applies to both universal and
// explicitly configured V7 routes, without another per-query input read.
func (s *Server) carryPreparedHistoricalQuality(ctx context.Context, projection *platformIntentProjectionResponse, covered map[string]bool) error {
	p, ok := ctx.Value(historicalQualityPreparationKey{}).(*historicalQualityPreparation)
	if !ok || p == nil || p.inputErr != nil || !s.qualityInputSourceUnchanged(ctx, p.source) || s.checkOriginalQualityInputSource(ctx, p.source) != nil {
		return nil // Missing optional history never prevents independent availability.
	}
	facts := append([]platformconfig.DNSSelectionObservation(nil), projection.RuntimeSnapshot.DNSSelections...)
	for index, fact := range facts {
		key := fact.NodeID + "\x00" + fact.Hostname
		if !covered[key] || fact.Type != "A" {
			continue
		}
		for _, prior := range p.facts[key] {
			if s.historicalQualityFactUnchanged(ctx, prior) {
				fact.RetainedPhysicalEvidence = retainedPhysicalHistory(fact, retainedPhysicalHistory(prior.fact, nil))
			}
		}
		fact.SourceDigest, fact.SourceGeneration = "", ""
		digest, err := platformconfig.Digest(fact)
		if err != nil {
			return err
		}
		fact.SourceDigest, fact.SourceGeneration = digest, "dns-observation_"+strings.TrimPrefix(digest, "sha256:")
		facts[index] = fact
	}
	if s.qualityInputSourceUnchanged(ctx, p.source) {
		projection.RuntimeSnapshot.DNSSelections = facts
	}
	return ctx.Err()
}

// Comparison history is audit data, not the current serving selection. Never
// replace it with a learning receipt or a receipt that only remembers an order.
// Replaying at the original clock preserves the original evaluator semantics.
func replayablePhysicalHistory(raw json.RawMessage, hostname string) (edgequality.Receipt, time.Time, bool) {
	receipt, _, at, ok := replayablePhysicalHistorySelection(raw, hostname)
	return receipt, at, ok
}

const replayablePhysicalHistoryCacheLimit = 2048

type replayablePhysicalHistoryCacheKey struct {
	digest   [32]byte
	hostname string
}

type replayablePhysicalHistoryCacheValue struct {
	ok              bool
	at              time.Time
	selectionDigest string
}

var replayablePhysicalHistoryCache struct {
	mu      sync.RWMutex
	entries map[replayablePhysicalHistoryCacheKey]replayablePhysicalHistoryCacheValue
	order   []replayablePhysicalHistoryCacheKey
}

func lookupReplayablePhysicalHistoryCache(raw json.RawMessage, hostname string) (replayablePhysicalHistoryCacheKey, replayablePhysicalHistoryCacheValue, bool) {
	key := replayablePhysicalHistoryCacheKey{digest: sha256.Sum256(raw), hostname: hostname}
	replayablePhysicalHistoryCache.mu.RLock()
	val, hit := replayablePhysicalHistoryCache.entries[key]
	replayablePhysicalHistoryCache.mu.RUnlock()
	return key, val, hit
}

func storeReplayablePhysicalHistoryCache(key replayablePhysicalHistoryCacheKey, val replayablePhysicalHistoryCacheValue) {
	replayablePhysicalHistoryCache.mu.Lock()
	defer replayablePhysicalHistoryCache.mu.Unlock()
	if replayablePhysicalHistoryCache.entries == nil {
		replayablePhysicalHistoryCache.entries = make(map[replayablePhysicalHistoryCacheKey]replayablePhysicalHistoryCacheValue, replayablePhysicalHistoryCacheLimit)
	}
	if _, exists := replayablePhysicalHistoryCache.entries[key]; exists {
		return
	}
	if len(replayablePhysicalHistoryCache.order) >= replayablePhysicalHistoryCacheLimit {
		delete(replayablePhysicalHistoryCache.entries, replayablePhysicalHistoryCache.order[0])
		replayablePhysicalHistoryCache.order = replayablePhysicalHistoryCache.order[1:]
	}
	replayablePhysicalHistoryCache.entries[key] = val
	replayablePhysicalHistoryCache.order = append(replayablePhysicalHistoryCache.order, key)
}

func prewarmReplayablePhysicalHistoryMeta(raw json.RawMessage, hostname string, receipt edgequality.Receipt, selection *model.DNSPhysicalSelection) {
	if len(raw) == 0 || len(raw) > 8<<20 || selection == nil || hostname == "" {
		return
	}
	if edgequality.DNSHostname(receipt.Snapshot) != hostname ||
		receipt.Snapshot.Policy.Version == "network-only-experiment-v1" {
		return
	}
	key := replayablePhysicalHistoryCacheKey{digest: sha256.Sum256(raw), hostname: hostname}
	if selection.BusinessAllocation != nil {
		storeReplayablePhysicalHistoryCache(key, replayablePhysicalHistoryCacheValue{})
		return
	}
	var at time.Time
	var ok bool
	if selection.QualityState == "measured" {
		at = selection.CapturedAt
		if selection.QualityObservedAt != nil {
			at = *selection.QualityObservedAt
		}
		ok = true
	} else if h := receipt.Snapshot.HistoricalEvidence; h != nil && receipt.Result.History != nil && edgequality.ValidateHistoricalEvidence(receipt.Snapshot) == nil {
		at = receipt.Result.History.ObservedAt
		ok = true
	} else if len(receipt.Snapshot.ServiceReceipts) == 0 {
		storeReplayablePhysicalHistoryCache(key, replayablePhysicalHistoryCacheValue{})
		return
	} else {
		return
	}
	val := replayablePhysicalHistoryCacheValue{ok: ok, at: at}
	if ok {
		val.selectionDigest, _ = platformconfig.Digest(selection)
	}
	storeReplayablePhysicalHistoryCache(key, val)
}

func replayablePhysicalHistoryMeta(raw json.RawMessage, hostname string) (time.Time, string, bool) {
	if len(raw) == 0 || len(raw) > 8<<20 {
		return time.Time{}, "", false
	}
	key, cached, hit := lookupReplayablePhysicalHistoryCache(raw, hostname)
	if hit {
		return cached.at, cached.selectionDigest, cached.ok
	}
	var receipt edgequality.Receipt
	if json.Unmarshal(raw, &receipt) != nil {
		storeReplayablePhysicalHistoryCache(key, replayablePhysicalHistoryCacheValue{})
		return time.Time{}, "", false
	}
	selection, at, ok := replayablePhysicalHistoryReceipt(receipt, hostname)
	val := replayablePhysicalHistoryCacheValue{ok: ok, at: at}
	if ok && selection != nil {
		val.selectionDigest, _ = platformconfig.Digest(selection)
	}
	storeReplayablePhysicalHistoryCache(key, val)
	return val.at, val.selectionDigest, val.ok
}

func replayablePhysicalHistorySelection(raw json.RawMessage, hostname string) (edgequality.Receipt, *model.DNSPhysicalSelection, time.Time, bool) {
	var receipt edgequality.Receipt
	if len(raw) == 0 || len(raw) > 8<<20 {
		return receipt, nil, time.Time{}, false
	}
	key, cached, hit := lookupReplayablePhysicalHistoryCache(raw, hostname)
	if hit && !cached.ok {
		return receipt, nil, time.Time{}, false
	}
	if json.Unmarshal(raw, &receipt) != nil {
		storeReplayablePhysicalHistoryCache(key, replayablePhysicalHistoryCacheValue{})
		return receipt, nil, time.Time{}, false
	}
	selection, at, ok := replayablePhysicalHistoryReceipt(receipt, hostname)
	if !hit {
		val := replayablePhysicalHistoryCacheValue{ok: ok, at: at}
		if ok && selection != nil {
			val.selectionDigest, _ = platformconfig.Digest(selection)
		}
		storeReplayablePhysicalHistoryCache(key, val)
	}
	return receipt, selection, at, ok
}

func replayablePhysicalHistoryReceipt(receipt edgequality.Receipt, hostname string) (*model.DNSPhysicalSelection, time.Time, bool) {
	if edgequality.DNSHostname(receipt.Snapshot) != hostname ||
		receipt.Snapshot.Policy.Version == "network-only-experiment-v1" {
		return nil, time.Time{}, false
	}
	selection, err := compileBoundPhysicalQualitySelection(receipt, receipt.Snapshot.CapturedAt)
	if err != nil || selection.BusinessAllocation != nil {
		return nil, time.Time{}, false
	}
	if selection.QualityState == "measured" {
		at := selection.CapturedAt
		if selection.QualityObservedAt != nil {
			at = *selection.QualityObservedAt
		}
		return selection, at, true
	}
	if h := receipt.Snapshot.HistoricalEvidence; h != nil && receipt.Result.History != nil && edgequality.ValidateHistoricalEvidence(receipt.Snapshot) == nil {
		return selection, receipt.Result.History.ObservedAt, true
	}
	// Consensus roots carry independent, exact service/path histories. Keep the
	// complete root so a later binding cannot silently omit another owner.
	var oldest time.Time
	for _, child := range receipt.Snapshot.ServiceReceipts {
		_, at, ok := replayablePhysicalHistoryReceipt(child, hostname)
		if !ok {
			return nil, time.Time{}, false
		}
		if oldest.IsZero() || at.Before(oldest) {
			oldest = at
		}
	}
	return selection, oldest, !oldest.IsZero()
}

func retainedPhysicalHistory(fact platformconfig.DNSSelectionObservation, next json.RawMessage) json.RawMessage {
	if fact.Type != "A" {
		return nil
	}
	var retained json.RawMessage
	var newest time.Time
	candidates := [3]json.RawMessage{fact.RetainedPhysicalEvidence, fact.PhysicalEvidence, next}
	for index, raw := range candidates {
		if len(raw) == 0 {
			continue
		}
		if index == 1 && retained != nil && bytes.Equal(raw, fact.RetainedPhysicalEvidence) {
			continue
		}
		if index == 2 && retained != nil && bytes.Equal(raw, retained) {
			continue
		}
		at, derived, ok := replayablePhysicalHistoryMeta(raw, fact.Hostname)
		if ok && index == 1 {
			declared, _ := platformconfig.Digest(fact.PhysicalSelection)
			ok = fact.PhysicalSelection != nil && declared == derived
		}
		if ok && (retained == nil || at.After(newest)) {
			retained, newest = raw, at
		}
	}
	return append(json.RawMessage(nil), retained...)
}
