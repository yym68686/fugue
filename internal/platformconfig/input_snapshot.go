package platformconfig

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"sync"
)

const (
	canonicalEvidenceHashRingSize = 4096
	canonicalEvidenceMapMaxItems  = 256
	canonicalEvidenceMapMaxBytes  = 256 << 10
)

type canonicalEvidenceCache struct {
	mu        sync.RWMutex
	canonical map[[32]byte]struct{}
	ring      [][32]byte
	ringPos   int
	rewritten map[[32]byte][]byte
	rewOrder  [][32]byte
}

var physicalEvidenceCanonicalCache canonicalEvidenceCache

func (c *canonicalEvidenceCache) lookup(sum [32]byte, raw json.RawMessage) (json.RawMessage, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if _, ok := c.canonical[sum]; ok {
		return raw, true
	}
	if cached, ok := c.rewritten[sum]; ok {
		return bytes.Clone(cached), true
	}
	return nil, false
}

func (c *canonicalEvidenceCache) store(sum [32]byte, raw, canonical []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if bytes.Equal(raw, canonical) {
		if c.canonical == nil {
			c.canonical = make(map[[32]byte]struct{}, canonicalEvidenceHashRingSize)
			c.ring = make([][32]byte, 0, canonicalEvidenceHashRingSize)
		}
		if _, exists := c.canonical[sum]; exists {
			return
		}
		if len(c.ring) < canonicalEvidenceHashRingSize {
			c.ring = append(c.ring, sum)
		} else {
			delete(c.canonical, c.ring[c.ringPos])
			c.ring[c.ringPos] = sum
			c.ringPos = (c.ringPos + 1) % canonicalEvidenceHashRingSize
		}
		c.canonical[sum] = struct{}{}
		return
	}
	if len(canonical) > canonicalEvidenceMapMaxBytes {
		return
	}
	if c.rewritten == nil {
		c.rewritten = make(map[[32]byte][]byte, canonicalEvidenceMapMaxItems)
	}
	if _, exists := c.rewritten[sum]; exists {
		return
	}
	if len(c.rewOrder) >= canonicalEvidenceMapMaxItems {
		delete(c.rewritten, c.rewOrder[0])
		c.rewOrder = c.rewOrder[1:]
	}
	c.rewritten[sum] = bytes.Clone(canonical)
	c.rewOrder = append(c.rewOrder, sum)
}

func canonicalPhysicalEvidence(raw json.RawMessage) (json.RawMessage, error) {
	sum := sha256.Sum256(raw)
	if cached, ok := physicalEvidenceCanonicalCache.lookup(sum, raw); ok {
		return cached, nil
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil || len(bytes.Trim(raw[decoder.InputOffset():], " \t\r\n")) != 0 {
		return nil, fmt.Errorf("invalid physical evidence JSON")
	}
	canonical, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	physicalEvidenceCanonicalCache.store(sum, raw, canonical)
	return canonical, nil
}

func canonicalizeDNSSelectionEvidence(fact *DNSSelectionObservation) error {
	// Capture can copy the same evidence into both fields. Only exact input
	// equality permits reuse; neither observation metadata nor a claimed digest
	// establishes content equality.
	if len(fact.RetainedPhysicalEvidence) != 0 {
		same := bytes.Equal(fact.PhysicalEvidence, fact.RetainedPhysicalEvidence)
		canonical, err := canonicalPhysicalEvidence(fact.RetainedPhysicalEvidence)
		if err != nil {
			return err
		}
		fact.RetainedPhysicalEvidence = canonical
		if same {
			fact.PhysicalEvidence = bytes.Clone(canonical)
			return nil
		}
	}
	if len(fact.PhysicalEvidence) != 0 {
		canonical, err := canonicalPhysicalEvidence(fact.PhysicalEvidence)
		if err != nil {
			return err
		}
		fact.PhysicalEvidence = canonical
	}
	return nil
}

func DecodeRuntimeSnapshotContent(content map[string]any) (RuntimeSnapshot, error) {
	raw, err := json.Marshal(content)
	if err != nil {
		return RuntimeSnapshot{}, err
	}
	return DecodeRuntimeSnapshotJSON(raw)
}

func DecodeRuntimeSnapshotJSON(raw []byte) (RuntimeSnapshot, error) {
	var snapshot RuntimeSnapshot
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&snapshot); err != nil {
		return snapshot, err
	}
	if decoder.Decode(new(any)) != io.EOF {
		return snapshot, fmt.Errorf("runtime snapshot has trailing JSON")
	}
	return snapshot, nil
}

func RuntimeSnapshotContentDigest(content map[string]any) (string, error) {
	snapshot, err := DecodeRuntimeSnapshotContent(content)
	if err != nil {
		return "", err
	}
	return RuntimeSnapshotDigest(snapshot)
}
