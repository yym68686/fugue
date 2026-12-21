package dnsserver

import (
	"reflect"
	"slices"
	"time"

	"fugue/internal/platformconfig"
)

// Project the larger global pool onto the smaller for a forward-only
// comparison. Apply this in either direction, one hostname at a time.
// A replacement still fails exact target equality. Never trim a signed
// plan, a query fact or the evidence used to renew a retained checkpoint.
func projectDNSExpansions(base dnsServingPayload, records map[string]platformconfig.DNSReadinessRecord, baseIntents, intents map[string][]platformconfig.DNSIntent) map[string]map[string]bool {
	if base.Policy.PublicationRole != "" || base.CellDNSSource != nil || base.routeSources != nil {
		return nil
	}
	expansions := map[string]map[string]bool{}
	for _, common := range base.Plan.Records {
		host := common.Hostname
		larger := records[host]
		added := dnsExpansionAddresses(common, larger)
		if len(added) == 0 {
			continue
		}
		expansions[host] = added
		larger.Targets = slices.DeleteFunc(slices.Clone(larger.Targets), func(t platformconfig.DNSReadinessTarget) bool { return added[t.Address] })
		records[host] = larger
		// Eligibility can change without changing the declared addresses.
		// In that case keep both declarations intact.
		if reflect.DeepEqual(baseIntents[host], intents[host]) {
			continue
		}
		for i := range intents[host] {
			intent := &intents[host][i]
			if intent.Type == "A" || intent.Type == "AAAA" {
				intent.Values = dnsSharedAddresses(intent.Values, added)
			}
		}
	}
	return expansions
}

func dnsExpansionAddresses(before, after platformconfig.DNSReadinessRecord) map[string]bool {
	if len(before.Targets) == 0 || len(after.Targets) <= len(before.Targets) {
		return nil
	}
	prior := map[string]bool{}
	for _, target := range before.Targets {
		prior[target.Address] = true
	}
	added := map[string]bool{}
	for _, target := range after.Targets {
		if !prior[target.Address] {
			added[target.Address] = true
		}
	}
	return added
}

func dnsSharedAddresses(values []string, added map[string]bool) []string {
	return slices.DeleteFunc(slices.Clone(values), func(ip string) bool { return added[ip] })
}

// A pending publication may prove the shared pool, never admit a new address
// or count it towards quorum. Limit the freshly built per-record evidence,
// not the signed plan, the complete candidate scan or another alias's facts.
// Decision capture and replay therefore see precisely the same proof set.
func newDNSRecordTransition(old, next *dnsServingState, hosts map[string]bool) *dnsRecordTransition {
	previous := map[string]platformconfig.DNSReadinessRecord{}
	for _, record := range old.payload.Plan.Records {
		previous[record.Hostname] = record
	}
	for _, record := range next.payload.Plan.Records {
		host := record.Hostname
		if !hosts[host] {
			continue
		}
		added := dnsExpansionAddresses(previous[host], record)
		if len(added) == 0 {
			continue
		}
		blocked := map[string]bool{}
		for _, target := range record.Targets {
			if added[target.Address] {
				for _, id := range target.ProbeIDs {
					blocked[id] = true
				}
			}
		}
		for _, zone := range next.zones {
			for i := range zone.records[host] {
				row := &zone.records[host][i]
				// The rejected candidate's diagnostic capture can still refer to
				// the original slice. Its observations must stay intact.
				row.facts = slices.DeleteFunc(slices.Clone(row.facts), func(f dnsReadinessFact) bool { return blocked[f.ProbeID] })
			}
		}
	}
	return &dnsRecordTransition{state: next, hosts: hosts}
}

// A candidate sweep can straddle an Edge rollout. Normally we reuse old
// observations and probe changed paths again. When an expanded pool's
// shared targets are split, that schedule misses the only endpoints
// which can still advance. Identify those records after authorization.
// This only schedules work. The normal publication filter, sweep deadline,
// assignment recheck and exact successor validation remain authoritative.
func dnsSplitExpansionPaths(old *dnsServingState, bridge *dnsReleaseBridge, hosts map[string]bool, observed []dnsReadinessFact, now time.Time) map[string]bool {
	if !old.record.Positive || len(hosts) == 0 || old.payload.Policy.PublicationRole != "" || bridge.payload.Policy.PublicationRole != "" ||
		old.payload.CellDNSSource != nil || bridge.payload.CellDNSSource != nil || old.payload.routeSources != nil || bridge.payload.routeSources != nil {
		return nil
	}
	after := make(map[string]platformconfig.DNSReadinessRecord)
	for _, record := range bridge.payload.Plan.Records {
		if hosts[record.Hostname] {
			after[record.Hostname] = record
		}
	}
	var expanded []platformconfig.DNSReadinessRecord
	for _, r := range old.payload.Plan.Records {
		if len(dnsExpansionAddresses(r, after[r.Hostname])) > 0 {
			expanded = append(expanded, r)
		}
	}
	if len(expanded) == 0 {
		return nil
	}

	prior := map[string]dnsReadinessFact{}
	next := map[string]dnsReadinessFact{}
	for id, f := range validDNSReadinessFacts(old.payload.Plan, old.payload.Policy.DNSReadiness, observed, now) {
		if f.Proof.TrafficRelease == nil {
			continue
		}
		if dnsFactMatchesRelease(f, old.record.Parent, old.record.Candidate, old.routeID, old.payload) {
			prior[id] = f
		} else if dnsFactMatchesRelease(f, bridge.parent, bridge.candidate, bridge.routeID, bridge.payload) {
			next[id] = f
		}
	}
	if len(prior) == 0 || len(next) == 0 {
		return nil
	}

	split := map[string]bool{}
	paths := map[string]bool{}
record:
	for _, r := range expanded {
		if dnsRecordQuorum(r, prior) || dnsRecordQuorum(r, next) {
			continue
		}
		// A partial, duplicate or negative path keeps the regular schedule.
		for _, t := range r.Targets {
			for _, id := range t.ProbeIDs {
				if !prior[id].Ready && !next[id].Ready {
					continue record
				}
			}
		}
		split[r.Hostname] = true
		for _, t := range r.Targets {
			for _, id := range t.ProbeIDs {
				paths[id] = true
			}
		}
	}
	// A path may also serve an unrelated alias. Never change its refresh
	// decision unless every record using it needs the same intervention.
	for _, r := range old.payload.Plan.Records {
		if split[r.Hostname] {
			continue
		}
		for _, t := range r.Targets {
			for _, id := range t.ProbeIDs {
				delete(paths, id)
			}
		}
	}
	return paths
}
