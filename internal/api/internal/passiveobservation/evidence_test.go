package passiveobservation

import (
	"net/netip"
	"testing"

	"fugue/internal/frontnetwork"
	"fugue/internal/platformconfig"
	"fugue/internal/testkit"
)

func TestPassiveFrontExplorationHold(t *testing.T) {
	for _, test := range []struct {
		stats *frontnetwork.PassiveStats
		want  bool
	}{
		{nil, true},
		{&frontnetwork.PassiveStats{RecentForwardOK: 30, RecentForwardError: 3}, false},
		{&frontnetwork.PassiveStats{RecentForwardOK: 6, RecentForwardError: 3}, false},
		{&frontnetwork.PassiveStats{RecentForwardOK: 7, RecentForwardError: 3}, true},
		{&frontnetwork.PassiveStats{RecentForwardOK: 30, RecentForwardError: 9}, true},
	} {
		if got := ExplorationHold(test.stats); got != test.want {
			t.Fatalf("incorrect exploration brake for %+v: %v", test.stats, got)
		}
	}
}

func TestPassiveASNMappingNeedsAgreementAcrossDNSAuthorities(t *testing.T) {
	policies := []platformconfig.DNSClientPolicy{
		{NodeID: "dns-a", Rules: []platformconfig.DNSClientRule{{CIDR: "198.51.100.0/24", ASN: "AS64496"}}},
		{NodeID: "dns-b", Rules: []platformconfig.DNSClientRule{{CIDR: "198.51.100.0/24", ASN: "64496"}}},
	}
	prefix := netip.MustParsePrefix("198.51.100.0/24")
	resolve, rules, err := BuildResolver(policies)
	testkit.Require(t, !(err != nil || rules != 2 || resolve(prefix) != 64496), "shared signed mapping was not used", err)
	for _, asn := range []string{"64497", ""} {
		policies[1].Rules[0].ASN = asn
		resolve, _, err := BuildResolver(policies)
		testkit.Require(t, !(err != nil || resolve(prefix) != 0), "conflicting or missing ASN was used", err)
	}
}
