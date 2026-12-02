package passiveobservation

import (
	"net/netip"
	"reflect"
	"testing"

	"fugue/internal/edgequality"
	"fugue/internal/frontnetwork"
	"fugue/internal/passiveasn"
	"fugue/internal/platformconfig"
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
	if err != nil || rules != 2 || resolve(prefix) != 64496 {
		t.Fatal("shared signed mapping was not used", err)
	}
	for _, asn := range []string{"64497", ""} {
		policies[1].Rules[0].ASN = asn
		resolve, _, err := BuildResolver(policies)
		if err != nil || resolve(prefix) != 0 {
			t.Fatal("conflicting or missing ASN was used", err)
		}
	}
}

func TestPassiveASNCohortsSurviveMissingSamplesButNotASNChange(t *testing.T) {
	p := netip.MustParsePrefix("203.0.113.0/24")
	history := []passiveasn.Binding{{Prefix: p, ASN: 64496}}
	if got := RetainCohorts(nil, history, func(netip.Prefix) uint32 { return 64496 }); !reflect.DeepEqual(got, history) {
		t.Fatal("missing samples dropped known eligible cohort", got)
	}
	if got := RetainCohorts(nil, history, func(netip.Prefix) uint32 { return 64497 }); len(got) != 0 {
		t.Fatal("historical cohort followed an incompatible ASN reassignment", got)
	}
}

func TestPassiveASNBulkMappingRefreshCannotReinterpretHistoricalEvidence(t *testing.T) {
	first := netip.MustParsePrefix("198.51.100.0/24")
	second := netip.MustParsePrefix("203.0.113.0/24")
	obs := edgequality.PassiveASNComparison{ASN: 64496, Prefixes: []netip.Prefix{first, second}}
	signedSource := map[netip.Prefix]uint32{first: 64496, second: 64496}
	lookup := func(p netip.Prefix) uint32 { return signedSource[p] }
	if !MatchesMapping(obs, lookup) {
		t.Fatal("stable mapping did not retain evidence")
	}
	signedSource[second] = 64497
	if MatchesMapping(obs, lookup) || MatchesMapping(edgequality.PassiveASNComparison{ASN: 64496}, lookup) {
		t.Fatal("changed or unbound mapping retained old evidence")
	}
}
