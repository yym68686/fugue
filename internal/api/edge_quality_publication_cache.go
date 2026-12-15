package api

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"fugue/internal/edgequality"
	"fugue/internal/model"
)

const verifiedPhysicalSelectionCacheLimit = 2048

type verifiedPhysicalSelectionEntry struct {
	policy      edgequality.Policy
	latency     map[string]edgequality.LatencyComparison
	dnsHostname string
	captured    []string
	pathBound   bool
	selection   *model.DNSPhysicalSelection
	notBefore   time.Time
	validUntil  time.Time
}

var verifiedPhysicalSelectionCache struct {
	mu      sync.RWMutex
	entries map[[32]byte]verifiedPhysicalSelectionEntry
	order   [][32]byte
}

func buildVerifiedPhysicalSelectionEntry(receipt edgequality.Receipt, selection *model.DNSPhysicalSelection, validUntil time.Time) verifiedPhysicalSelectionEntry {
	var latency map[string]edgequality.LatencyComparison
	remember := func(s edgequality.Snapshot) {
		if s.LatencyComparison != nil {
			if latency == nil {
				latency = map[string]edgequality.LatencyComparison{}
			}
			latency[edgequality.ServiceEvidenceKey(s)] = *s.LatencyComparison
		}
	}
	remember(receipt.Snapshot)
	captured := []string{edgequality.ServiceEvidenceKey(receipt.Snapshot)}
	pathBound := receipt.Snapshot.PathPrefix != ""
	if len(receipt.Snapshot.ServiceReceipts) > 0 {
		captured = make([]string, 0, len(receipt.Snapshot.ServiceReceipts))
		for _, service := range receipt.Snapshot.ServiceReceipts {
			remember(service.Snapshot)
			captured = append(captured, edgequality.ServiceEvidenceKey(service.Snapshot))
			pathBound = pathBound || service.Snapshot.PathPrefix != ""
		}
	}
	// Derive the earliest valid `now` (notBefore) so cached entries never accept
	// a clock earlier than any timestamp checked against `now`.
	notBefore := receipt.Snapshot.CapturedAt
	if selection.CapturedAt.After(notBefore) {
		notBefore = selection.CapturedAt
	}
	for _, c := range receipt.Snapshot.Candidates {
		if c.ProofObservedAt != nil && c.ProofObservedAt.After(notBefore) {
			notBefore = *c.ProofObservedAt
		}
	}
	for _, svc := range receipt.Snapshot.ServiceReceipts {
		if svc.Snapshot.CapturedAt.After(notBefore) {
			notBefore = svc.Snapshot.CapturedAt
		}
		for _, c := range svc.Snapshot.Candidates {
			if c.ProofObservedAt != nil && c.ProofObservedAt.After(notBefore) {
				notBefore = *c.ProofObservedAt
			}
		}
	}
	return verifiedPhysicalSelectionEntry{
		latency: latency, policy: receipt.Snapshot.Policy,
		dnsHostname: edgequality.DNSHostname(receipt.Snapshot),
		captured:    captured,
		pathBound:   pathBound,
		selection:   model.CloneDNSPhysicalSelection(selection),
		notBefore:   notBefore,
		validUntil:  validUntil,
	}
}

func prewarmVerifiedPhysicalSelection(raw json.RawMessage, receipt edgequality.Receipt, selection *model.DNSPhysicalSelection, validUntil, now time.Time) {
	if len(raw) == 0 || len(raw) > 8<<20 || selection == nil {
		return
	}
	entry := buildVerifiedPhysicalSelectionEntry(receipt, selection, validUntil)
	if !now.Before(entry.notBefore) && !now.After(entry.validUntil) {
		storeVerifiedPhysicalSelection(raw, entry)
	}
}

func lookupVerifiedPhysicalSelection(raw json.RawMessage, now time.Time) (verifiedPhysicalSelectionEntry, bool) {
	if len(raw) == 0 || len(raw) > 8<<20 {
		return verifiedPhysicalSelectionEntry{}, false
	}
	key := sha256.Sum256(raw)
	verifiedPhysicalSelectionCache.mu.RLock()
	entry, hit := verifiedPhysicalSelectionCache.entries[key]
	verifiedPhysicalSelectionCache.mu.RUnlock()
	if !hit {
		return verifiedPhysicalSelectionEntry{}, false
	}
	// Preserve every time-dependent check of compileBoundPhysicalQualitySelectionWithDeadline:
	// now must stay within [notBefore, validUntil] where notBefore is the latest
	// capture/observation/proof timestamp and validUntil is the earliest deadline.
	if now.Before(entry.notBefore) || now.After(entry.validUntil) {
		return verifiedPhysicalSelectionEntry{}, false
	}
	return entry, true
}

func storeVerifiedPhysicalSelection(raw json.RawMessage, entry verifiedPhysicalSelectionEntry) {
	if len(raw) == 0 || len(raw) > 8<<20 || entry.selection == nil {
		return
	}
	key := sha256.Sum256(raw)
	verifiedPhysicalSelectionCache.mu.Lock()
	defer verifiedPhysicalSelectionCache.mu.Unlock()
	if verifiedPhysicalSelectionCache.entries == nil {
		verifiedPhysicalSelectionCache.entries = make(map[[32]byte]verifiedPhysicalSelectionEntry, verifiedPhysicalSelectionCacheLimit)
	}
	if _, exists := verifiedPhysicalSelectionCache.entries[key]; exists {
		return
	}
	if len(verifiedPhysicalSelectionCache.order) >= verifiedPhysicalSelectionCacheLimit {
		delete(verifiedPhysicalSelectionCache.entries, verifiedPhysicalSelectionCache.order[0])
		verifiedPhysicalSelectionCache.order = verifiedPhysicalSelectionCache.order[1:]
	}
	verifiedPhysicalSelectionCache.entries[key] = entry
	verifiedPhysicalSelectionCache.order = append(verifiedPhysicalSelectionCache.order, key)
}

func verifiedPhysicalSelectionFromEvidence(raw json.RawMessage, now time.Time) (verifiedPhysicalSelectionEntry, error) {
	if entry, hit := lookupVerifiedPhysicalSelection(raw, now); hit {
		return entry, nil
	}
	var receipt edgequality.Receipt
	if err := json.Unmarshal(raw, &receipt); err != nil {
		return verifiedPhysicalSelectionEntry{}, fmt.Errorf("unmarshal physical receipt: %w", err)
	}
	selection, validUntil, err := compileBoundPhysicalQualitySelectionWithDeadline(receipt, now)
	if err != nil {
		return verifiedPhysicalSelectionEntry{}, err
	}
	entry := buildVerifiedPhysicalSelectionEntry(receipt, selection, validUntil)
	if !now.Before(entry.notBefore) && !now.After(entry.validUntil) {
		storeVerifiedPhysicalSelection(raw, entry)
	}
	return entry, nil
}
