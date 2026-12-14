package checkpoint

import (
	"bytes"
	"encoding/json"
	"fugue/internal/dnsserver"
	"fugue/internal/edgequality"
	"fugue/internal/passiveasn"
	"fugue/internal/passiveasn/evidence"
	"fugue/internal/testkit"
	"net/netip"
	"reflect"
	"testing"
	"time"
)

func TestObservationApplyKeepsOnlySameProcessDNSProof(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	prefix := netip.MustParsePrefix("198.51.100.0/24")
	cohorts := []passiveasn.Binding{{Prefix: prefix, ASN: 64496}}
	previous := DNSProof{Process: "process", PodUID: "pod", ScopeKey: "scope", Publication: dnsserver.DNSDecisionPublication{ArtifactID: "test-artifact"}, Verified: true, WireVerified: true}
	raw, err := json.Marshal(State{Mapping: "signed", Comparisons: map[string]edgequality.PassiveASNComparison{}, ObservedAt: now.Add(-time.Minute), Cohorts: cohorts, DNSProofs: map[string]DNSProof{"same": previous, "replaced": previous, "missing": previous}})
	testkit.NoErr(t, err)
	same := previous
	same.Verified, same.WireVerified = false, false
	replaced := same
	replaced.PodUID = "new-pod"
	pass := Observation{At: now,
		Attribution: evidence.Attribution{Mapping: "signed", Lookup: func(netip.Prefix) uint32 { return 64496 }},
		Holds:       []edgequality.PassiveEndpoint{{EdgeID: "test-edge", Address: "192.0.2.1"}},
		DNSProofs:   map[string]DNSProof{"same": same, "replaced": replaced}}
	encoded, result, err := pass.Apply(raw)
	testkit.NoErr(t, err)
	var next State
	testkit.NoErr(t, json.Unmarshal(encoded, &next))
	testkit.Requiref(t, !(len(next.DNSProofs) != 2 || next.DNSProofs["same"] != previous || next.DNSProofs["replaced"] != replaced ||
		result.DNSWireVerified != 1 || result.DNSVerified != 1 ||
		!next.ObservedAt.Equal(now) || !next.CohortExploration ||
		!reflect.DeepEqual(next.Cohorts, cohorts) || !reflect.DeepEqual(next.ExplorationHolds, pass.Holds)), "checkpoint transition dropped or reused the wrong evidence: %+v %+v", next, result)
	replay, _, err := pass.Apply(raw)
	testkit.Requiref(t, !(err != nil || !bytes.Equal(replay, encoded) || pass.DNSProofs["same"] != same), "the same checkpoint and pass must replay independently: %v", err)
	replay, _, err = pass.Apply(encoded)
	testkit.Requiref(t, !(err != nil || replay != nil), "same-timestamp pass without new comparisons must not rewrite: %v", err)
}

func TestObservationApplyIgnoresOptionalWitnessAtSizeLimit(t *testing.T) {
	pass := Observation{
		At:             time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC),
		Attribution:    evidence.Attribution{Mapping: "signed", Lookup: func(netip.Prefix) uint32 { return 0 }},
		Classification: evidence.ClosedClassification{Witness: &evidence.ClassificationWitness{Output: string(bytes.Repeat([]byte("x"), maxCheckpointBytes))}},
	}
	encoded, _, err := pass.Apply(nil)
	testkit.Requiref(t, !(err != nil || len(encoded) == 0 || bytes.Contains(encoded, []byte("classification_witness"))), "oversized optional witness blocked the checkpoint: %v", err)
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
	pair := edgequality.PassiveASNComparison{ASN: 64496, Family: 4, Left: a, Right: b, Preferred: a.EdgeID, ObservedAt: now.Add(-time.Minute), Prefixes: []netip.Prefix{prefix}}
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
	testkit.Require(t, !legacy.At.IsZero(), "fixture must contain a usable historical fleet")
	pass := Observation{At: now.Add(time.Minute), Windows: evidence.ClosedWindows{CurrentEnd: now}, Classification: evidence.ClosedClassification{Current: pairs}, Identities: map[string]edgequality.PassiveEdgeIdentity{a.EdgeID: {GroupID: a.GroupID, IPv4: a.Address}, b.EdgeID: {GroupID: b.GroupID, IPv4: b.Address}}, Attribution: evidence.Attribution{Mapping: "signed", Lookup: resolve}}
	for _, tc := range []struct {
		name string
		last State
		want time.Time
	}{{"legacy historical snapshot", State{FleetSnapshots: map[int]FleetSnapshot{4: legacy}}, now}, {"modern snapshot from just one window", State{FleetSnapshots: map[int]FleetSnapshot{4: legacy}, FleetLive: map[int][2]FleetSnapshot{4: {legacy}}}, time.Time{}}} {
		t.Run(tc.name, func(t *testing.T) {
			tc.last.Mapping = "signed"
			tc.last.Comparisons = map[string]edgequality.PassiveASNComparison{pair.Key(): pair}
			raw, err := json.Marshal(tc.last)
			testkit.NoErr(t, err)
			next, result, err := pass.Apply(raw)
			var state State
			testkit.Requiref(t, !(err != nil || json.Unmarshal(next, &state) != nil), "could not advance the retained state: %v", err)
			testkit.Requiref(t, !(!state.FleetBootstrap[4].At.Equal(tc.want) || !state.FleetLive[4][0].At.Equal(now) || !state.FleetLive[4][1].At.IsZero() || result.Retained != len(pairs) || result.Preferring != len(pairs)), "unexpected snapshot transition: bootstrap=%+v live=%+v result=%+v", state.FleetBootstrap, state.FleetLive, result)
			// A newly admitted peer has no samples. It cannot reset the
			// comparison between the original endpoints or acquire a rank.
			pass.Identities["cold"] = edgequality.PassiveEdgeIdentity{GroupID: "north", IPv4: "192.0.2.12"}
			defer delete(pass.Identities, "cold")
			next, _, err = pass.Apply(raw)
			testkit.NoErr(t, err)
			var cold State
			testkit.NoErr(t, json.Unmarshal(next, &cold))
			got := UsableFleetSnapshot(cold.FleetLive[4][0], 4, pass.At, edgequality.PassiveASNWindow, resolve)
			if !got.At.Equal(now) || len(got.Ranks) != 2 || got.Ranks[0].Edge != a || got.Ranks[1].Edge != b {
				t.Fatalf("cold peer invalidated or changed an existing comparison: %+v", got)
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
	testkit.Require(t, MatchesMapping(obs, lookup), "stable mapping did not retain evidence")
	signedSource[second] = 64497
	testkit.Require(t, !(MatchesMapping(obs, lookup) || MatchesMapping(edgequality.PassiveASNComparison{ASN: 64496}, lookup)), "changed or unbound mapping retained old evidence")
}
