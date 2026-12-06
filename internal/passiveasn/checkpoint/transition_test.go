package checkpoint

import (
	"bytes"
	"encoding/json"
	"net/netip"
	"reflect"
	"testing"
	"time"

	"fugue/internal/dnsserver"
	"fugue/internal/edgequality"
	"fugue/internal/passiveasn"
	"fugue/internal/passiveasn/evidence"
)

func TestObservationApplyKeepsOnlySameProcessDNSProof(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	prefix := netip.MustParsePrefix("198.51.100.0/24")
	cohorts := []passiveasn.Binding{{Prefix: prefix, ASN: 64496}}
	previous := DNSProof{Process: "process", PodUID: "pod", ScopeKey: "scope",
		Publication: dnsserver.DNSDecisionPublication{ArtifactID: "test-artifact"}, Verified: true, WireVerified: true}
	raw, err := json.Marshal(State{Mapping: "signed", Comparisons: map[string]edgequality.PassiveASNComparison{},
		ObservedAt: now.Add(-time.Minute), Cohorts: cohorts,
		DNSProofs: map[string]DNSProof{"same": previous, "replaced": previous, "missing": previous}})
	if err != nil {
		t.Fatal(err)
	}
	same := previous
	same.Verified, same.WireVerified = false, false
	replaced := same
	replaced.PodUID = "new-pod"
	pass := Observation{At: now,
		Attribution: evidence.Attribution{Mapping: "signed", Lookup: func(netip.Prefix) uint32 { return 64496 }},
		Holds:       []edgequality.PassiveEndpoint{{EdgeID: "test-edge", Address: "192.0.2.1"}},
		DNSProofs:   map[string]DNSProof{"same": same, "replaced": replaced}}
	encoded, result, err := pass.Apply(raw)
	if err != nil {
		t.Fatal(err)
	}
	var next State
	if err := json.Unmarshal(encoded, &next); err != nil {
		t.Fatal(err)
	}
	if len(next.DNSProofs) != 2 || next.DNSProofs["same"] != previous || next.DNSProofs["replaced"] != replaced ||
		result.DNSWireVerified != 1 || result.DNSVerified != 1 ||
		!next.ObservedAt.Equal(now) || !next.CohortExploration ||
		!reflect.DeepEqual(next.Cohorts, cohorts) || !reflect.DeepEqual(next.ExplorationHolds, pass.Holds) {
		t.Fatalf("checkpoint transition dropped or reused the wrong evidence: %+v %+v", next, result)
	}
	replay, _, err := pass.Apply(raw)
	if err != nil || !bytes.Equal(replay, encoded) || pass.DNSProofs["same"] != same {
		t.Fatalf("the same checkpoint and pass must replay independently: %v", err)
	}
	replay, _, err = pass.Apply(encoded)
	if err != nil || replay != nil {
		t.Fatalf("same-timestamp pass without new comparisons must not rewrite: %v", err)
	}
}

func TestObservationApplyIgnoresOptionalWitnessAtSizeLimit(t *testing.T) {
	pass := Observation{
		At:          time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC),
		Attribution: evidence.Attribution{Mapping: "signed", Lookup: func(netip.Prefix) uint32 { return 0 }},
		Classification: evidence.ClosedClassification{
			Witness: &evidence.ClassificationWitness{Output: string(bytes.Repeat([]byte("x"), maxCheckpointBytes))},
		},
	}
	encoded, _, err := pass.Apply(nil)
	if err != nil || len(encoded) == 0 || bytes.Contains(encoded, []byte("classification_witness")) {
		t.Fatalf("oversized optional witness blocked the checkpoint: %v", err)
	}
	for _, input := range [][]byte{[]byte("not-json"), bytes.Repeat([]byte(" "), maxCheckpointBytes+1)} {
		if next, _, err := pass.Apply(input); err == nil || next != nil {
			t.Fatal("read an invalid or oversized incumbent checkpoint")
		}
	}
}

func TestObservationApplyDoesNotPromoteOneLiveWindowToBootstrap(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	prefix := netip.MustParsePrefix("198.51.100.0/24")
	a := edgequality.PassiveEndpoint{EdgeID: "a", GroupID: "east", Address: "192.0.2.10"}
	b := edgequality.PassiveEndpoint{EdgeID: "b", GroupID: "west", Address: "192.0.2.11"}
	pair := edgequality.PassiveASNComparison{ASN: 64496, Family: 4, Left: a, Right: b,
		Preferred: a.EdgeID, ObservedAt: now.Add(-time.Minute), Prefixes: []netip.Prefix{prefix}}
	second, third := netip.MustParsePrefix("203.0.113.0/24"), netip.MustParsePrefix("192.0.2.0/24")
	mapping := map[netip.Prefix]uint32{prefix: 64496, second: 64497, third: 64498}
	resolve := func(p netip.Prefix) uint32 { return mapping[p] }
	pairs := []edgequality.PassiveASNComparison{pair}
	for _, p := range []netip.Prefix{second, third} {
		row := pair
		row.ASN, row.Prefixes = mapping[p], []netip.Prefix{p}
		pairs = append(pairs, row)
	}
	legacy := CaptureFleet(now, passiveasn.RankFleet(4, []edgequality.PassiveEndpoint{a, b}, pairs), pairs)
	if legacy.At.IsZero() {
		t.Fatal("fixture must contain a usable historical fleet")
	}
	pass := Observation{At: now.Add(time.Minute), Windows: evidence.ClosedWindows{CurrentEnd: now},
		Classification: evidence.ClosedClassification{Current: pairs},
		Identities: map[string]edgequality.PassiveEdgeIdentity{
			a.EdgeID: {GroupID: a.GroupID, IPv4: a.Address},
			b.EdgeID: {GroupID: b.GroupID, IPv4: b.Address},
		},
		Attribution: evidence.Attribution{Mapping: "signed", Lookup: resolve}}
	for _, tc := range []struct {
		name string
		last State
		want time.Time
	}{
		{"legacy historical snapshot", State{FleetSnapshots: map[int]FleetSnapshot{4: legacy}}, now},
		{"modern snapshot from just one window", State{FleetSnapshots: map[int]FleetSnapshot{4: legacy}, FleetLive: map[int][2]FleetSnapshot{4: {legacy}}}, time.Time{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.last.Mapping = "signed"
			tc.last.Comparisons = map[string]edgequality.PassiveASNComparison{pair.Key(): pair}
			raw, err := json.Marshal(tc.last)
			if err != nil {
				t.Fatal(err)
			}
			next, result, err := pass.Apply(raw)
			var state State
			if err != nil || json.Unmarshal(next, &state) != nil {
				t.Fatalf("could not advance the retained state: %v", err)
			}
			if !state.FleetBootstrap[4].At.Equal(tc.want) || !state.FleetLive[4][0].At.Equal(now) ||
				!state.FleetLive[4][1].At.IsZero() || result.Retained != len(pairs) || result.Preferring != len(pairs) {
				t.Fatalf("unexpected snapshot transition: bootstrap=%+v live=%+v result=%+v", state.FleetBootstrap, state.FleetLive, result)
			}
		})
	}
}

func TestPassiveASNCohortsSurviveMissingSamplesButNotASNChange(t *testing.T) {
	p := netip.MustParsePrefix("203.0.113.0/24")
	history := []passiveasn.Binding{{Prefix: p, ASN: 64496}}
	if got := retainCohorts(nil, history, func(netip.Prefix) uint32 { return 64496 }); !reflect.DeepEqual(got, history) {
		t.Fatal("missing samples dropped known eligible cohort", got)
	}
	if got := retainCohorts(nil, history, func(netip.Prefix) uint32 { return 64497 }); len(got) != 0 {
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
