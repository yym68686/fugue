package dnsserver

import (
	"slices"

	"fugue/internal/platformconfig"
)

// Compare an expanding global pool on its predecessor's addresses. The normal
// comparison still checks every shared target, path, owner, weight, group,
// policy and quorum. A replacement or removal cannot pass as an addition.
// Only comparison copies are trimmed. This is never used for proof rebinding.
func projectDNSExpansions(before dnsServingPayload, records map[string]platformconfig.DNSReadinessRecord, intents map[string][]platformconfig.DNSIntent) map[string]map[string]bool {
	if before.Policy.PublicationRole != "" || before.CellDNSSource != nil || before.routeSources != nil {
		return nil
	}
	expansions := map[string]map[string]bool{}
	for _, prior := range before.Plan.Records {
		host := prior.Hostname
		next := records[host]
		added := dnsExpansionAddresses(prior, next)
		if len(added) == 0 {
			continue
		}
		expansions[host] = added
		next.Targets = slices.DeleteFunc(slices.Clone(next.Targets), func(t platformconfig.DNSReadinessTarget) bool { return added[t.Address] })
		records[host] = next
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
