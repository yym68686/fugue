package passiveobservation

import (
	"net/netip"

	"fugue/internal/frontnetwork"
	"fugue/internal/passiveasn/evidence"
	"fugue/internal/platformconfig"
)

func BuildResolver(policies []platformconfig.DNSClientPolicy) (func(netip.Prefix) uint32, int, error) {
	return evidence.BuildResolver(policies)
}

// This is a canary safety brake, not a quality estimate. Count only explicit
// Front-to-Worker failures (not application status codes or client closes).
func ExplorationHold(stats *frontnetwork.PassiveStats) bool {
	if stats == nil {
		return true // require feedback before sending exploratory traffic
	}
	failures, ok := stats.RecentForwardError, stats.RecentForwardOK
	return failures >= 3 && (failures >= 10 || ok >= 10-failures) && failures > ok/9
}
