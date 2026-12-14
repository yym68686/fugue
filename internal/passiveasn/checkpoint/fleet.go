package checkpoint

import (
	"net/netip"
	"slices"
	"strings"
	"time"

	"fugue/internal/edgequality"
	"fugue/internal/passiveasn"
)

const passiveFleetSnapshotMaxBindings = 4096

// Live windows can prove an order for part of the inventory. An endpoint
// without a decisive comparison has no tier. Keep cycles in the input so
// CaptureFleet still rejects contradictory rankings.
func captureLiveFleet(at time.Time, family int, endpoints []edgequality.PassiveEndpoint, pairs []edgequality.PassiveASNComparison) FleetSnapshot {
	ranks := passiveasn.RankFleet(family, endpoints, pairs)
	ranks = slices.DeleteFunc(ranks, func(rank passiveasn.FleetRank) bool {
		return rank.ConfidentPeers == 0
	})
	return CaptureFleet(at, ranks, pairs)
}

// CaptureFleet binds the observed ranks to the exact prefixes that supported them.
func CaptureFleet(now time.Time, ranks []passiveasn.FleetRank, batches ...[]edgequality.PassiveASNComparison) FleetSnapshot {
	if len(ranks) < 2 || len(ranks) > 64 {
		return FleetSnapshot{}
	}
	members := make(map[edgequality.PassiveEndpoint]bool, len(ranks))
	for _, rank := range ranks {
		if rank.Tier == 0 || rank.EvidenceAt.IsZero() || rank.EvidenceAt.After(now) {
			return FleetSnapshot{}
		}
		members[rank.Edge] = true
	}
	bindings := make(map[netip.Prefix]uint32)
	for _, batch := range batches {
		for _, pair := range batch {
			if pair.Family != ranks[0].Family || !members[pair.Left] || !members[pair.Right] {
				continue
			}
			for _, prefix := range pair.Prefixes {
				if asn := bindings[prefix]; asn != 0 && asn != pair.ASN {
					return FleetSnapshot{}
				}
				bindings[prefix] = pair.ASN
				if len(bindings) > passiveFleetSnapshotMaxBindings {
					return FleetSnapshot{}
				}
			}
		}
	}
	if len(bindings) == 0 {
		return FleetSnapshot{}
	}
	out := FleetSnapshot{At: now, Ranks: slices.Clone(ranks), Bindings: make([]passiveasn.Binding, 0, len(bindings))}
	for prefix, asn := range bindings {
		out.Bindings = append(out.Bindings, passiveasn.Binding{Prefix: prefix, ASN: asn})
	}
	slices.SortFunc(out.Bindings, func(a, b passiveasn.Binding) int { return strings.Compare(a.Prefix.String(), b.Prefix.String()) })
	return out
}

// Matches checks whether the snapshot still describes the same fleet and ASN mapping.
func (p FleetSnapshot) Matches(now time.Time, live []passiveasn.FleetRank, resolve func(netip.Prefix) uint32) bool {
	if p.At.IsZero() || p.At.After(now) || len(p.Bindings) == 0 || len(p.Bindings) > passiveFleetSnapshotMaxBindings ||
		len(live) < 2 || len(live) > 64 || len(live) != len(p.Ranks) {
		return false
	}
	// RankFleet returns canonical Edge ID order. Do not reuse numeric tiers
	// across an inventory change or combine ranks from unrelated snapshots.
	for i, r := range p.Ranks {
		if r.Edge != live[i].Edge || r.Family != live[i].Family || r.Tier <= 0 || r.EvidenceAt.IsZero() || r.EvidenceAt.After(p.At) {
			return false
		}
	}
	for _, b := range p.Bindings {
		if b.ASN == 0 || resolve(b.Prefix) != b.ASN {
			return false
		}
	}
	return true
}

// UsableFleetSnapshot also enforces the consumer's freshness and uniqueness bounds.
func UsableFleetSnapshot(snapshot FleetSnapshot, family int, now time.Time, maxAge time.Duration, resolve func(netip.Prefix) uint32) FleetSnapshot {
	if now.Sub(snapshot.At) > maxAge || !snapshot.Matches(now, snapshot.Ranks, resolve) {
		return FleetSnapshot{}
	}
	seen := map[string]bool{}
	for _, rank := range snapshot.Ranks {
		if rank.Family != family || now.Sub(rank.EvidenceAt) > maxAge || seen[rank.Edge.EdgeID] {
			return FleetSnapshot{}
		}
		seen[rank.Edge.EdgeID] = true
	}
	return snapshot
}

// SelectFleet ranks current evidence and retains an intact historical fallback.
func SelectFleet(now time.Time, family int, endpoints []edgequality.PassiveEndpoint, comparisons, estimates []edgequality.PassiveASNComparison,
	replayAt time.Time, replayComparisons, replayEstimates []edgequality.PassiveASNComparison, previous FleetSnapshot, resolve func(netip.Prefix) uint32,
) (live, effective []passiveasn.FleetRank, retained FleetSnapshot, fallbackAt time.Time) {
	live = passiveasn.RankFleet(family, endpoints, comparisons, estimates)
	if !previous.Matches(now, live, resolve) {
		previous = FleetSnapshot{}
	}
	if !slices.ContainsFunc(live, func(r passiveasn.FleetRank) bool { return r.Tier == 0 }) {
		retained = CaptureFleet(now, live, comparisons, estimates)
		if !retained.Matches(now, live, resolve) {
			retained = previous
		}
		return live, live, retained, time.Time{}
	}
	// Bootstrap from an actual independently replayed historical window,
	// not by mixing individual ranks or counting a tie as a win.
	if replayAt.After(previous.At) && (len(replayComparisons) != 0 || len(replayEstimates) != 0) {
		prior := passiveasn.RankFleet(family, endpoints, replayComparisons, replayEstimates)
		if snap := CaptureFleet(replayAt, prior, replayComparisons, replayEstimates); snap.Matches(now, live, resolve) {
			previous = snap
		}
	}
	if previous.At.IsZero() {
		if scored := passiveasn.RankComparableFleet(live, comparisons, estimates); len(scored) != 0 {
			snapshot := CaptureFleet(now, scored, comparisons, estimates)
			if snapshot.Matches(now, live, resolve) {
				return live, scored, snapshot, time.Time{}
			}
		}
		return live, live, previous, time.Time{}
	}
	effective = slices.Clone(previous.Ranks)
	for i := range effective {
		effective[i].Basis = "historical_" + effective[i].Basis
	}
	return live, effective, previous, previous.At
}
