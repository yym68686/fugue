// Package backendproof interprets evidence from an already authenticated
// Passive ASN backend. The caller selects and verifies the serving Pod.
package backendproof

import (
	"crypto/sha256"
	"encoding/hex"
	"net/netip"
	"strings"
	"time"

	"fugue/internal/edgequality"
	"fugue/internal/frontnetwork"
	"fugue/internal/model"
)

// BindFrontBatch binds each accepted sample to the verified Front.
func BindFrontBatch(batch frontnetwork.PassiveBatch, node model.EdgeNode, identity *edgequality.PassiveFrontIdentity, now time.Time) ([]model.EdgeNetworkSample, string) {
	if identity == nil || identity.Backend.PodUID == "" || identity.ProcessStartedAt.IsZero() ||
		batch.Schema != frontnetwork.PassiveSchema || batch.EdgeID != node.ID || batch.GroupID != node.EdgeGroupID ||
		batch.Samples == nil || len(batch.Samples) > frontnetwork.PassiveBatchLimit {
		return nil, "batch_identity"
	}
	buckets := make(map[time.Time]int)
	prefixes := make(map[time.Time]map[string]int)
	seen := make(map[string]bool)
	out := make([]model.EdgeNetworkSample, 0, len(batch.Samples))
	oldest := now.Truncate(frontnetwork.PassiveInterval).Add(-frontnetwork.PassiveBuckets * frontnetwork.PassiveInterval)
	for _, c := range batch.Samples {
		if c.Backend != nil || model.ValidateEdgeClientNetworkSample(&c) != nil || c.RTTMS == nil || *c.RTTMS <= 0 ||
			c.ObservedAt.After(now) || c.ObservedAt.Before(oldest) || c.StartedAt.Before(identity.ProcessStartedAt) || seen[c.ConnectionID] {
			return nil, "batch_sample"
		}
		seen[c.ConnectionID] = true
		bucket := c.ObservedAt.UTC().Truncate(frontnetwork.PassiveInterval)
		buckets[bucket]++
		if prefixes[bucket] == nil {
			prefixes[bucket] = make(map[string]int)
		}
		prefixes[bucket][c.Scope]++
		if buckets[bucket] > frontnetwork.PassiveBucketLimit || prefixes[bucket][c.Scope] > frontnetwork.PassivePrefixLimit {
			return nil, "batch_limit"
		}
		prefix, _ := netip.ParsePrefix(strings.TrimPrefix(c.Scope, "tcp_peer:"))
		if (prefix.Addr().Is4() && identity.IPv4 == "") || (!prefix.Addr().Is4() && identity.IPv6 == "") {
			continue // Not a publicly exposed address family for this service.
		}
		c.Backend = &identity.Backend
		key := sha256.Sum256([]byte(identity.Backend.PodUID + "\x00" + c.ConnectionID))
		out = append(out, model.EdgeNetworkSample{ID: "front_passive_" + hex.EncodeToString(key[:]), EdgeID: node.ID,
			EdgeGroupID: node.EdgeGroupID, Source: model.EdgeNetworkPassiveFrontSource, ClientNetwork: &c, ObservedAt: c.ObservedAt})
	}
	return out, "ready"
}
