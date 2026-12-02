package checkpoint

import (
	"encoding/json"
	"net/netip"
	"testing"

	"fugue/internal/edgequality"
)

func TestAdvanceContinuesLegacyEvidenceWithoutRenewingIt(t *testing.T) {
	const legacy = `{
	  "mapping":"signed-rules",
	  "comparisons":{"64496/4/edge-a/edge-b":{
	    "asn":64496,"family":4,"left":{"edge_id":"edge-a"},"right":{"edge_id":"edge-b"},
	    "preferred":"edge-a","observed_at":"2026-01-01T00:50:00Z","prefixes":["198.51.100.0/24"]}},
	  "cohorts":[{"prefix":"198.51.100.0/24","asn":64496}],
	  "observed_at":"2026-01-01T01:00:00Z",
	  "dns_proofs":{"dns-a":{"Process":"dns-process","PodUID":"dns-pod","ScopeKey":"global","WireVerified":true,"Verified":true}}
	}`
	var before State
	if err := json.Unmarshal([]byte(legacy), &before); err != nil {
		t.Fatal(err)
	}
	in := AdvanceInput{
		Now:     before.ObservedAt.Add(edgequality.PassiveASNInterval),
		Mapping: before.Mapping, Resolve: func(netip.Prefix) uint32 { return 64496 },
		DNSProofs: map[string]DNSProof{"dns-a": {Process: "dns-process", PodUID: "dns-pod", ScopeKey: "global"}},
	}
	raw, result, err := Advance([]byte(legacy), in)
	if err != nil || result.Retained != 1 || result.Preferring != 1 || result.DNSVerified != 1 || result.DNSWireVerified != 1 {
		t.Fatalf("legacy observation: result=%+v err=%v", result, err)
	}
	if in.DNSProofs["dns-a"].Verified {
		t.Fatal("advancing the checkpoint mutated the captured DNS input")
	}
	var next State
	if err := json.Unmarshal(raw, &next); err != nil {
		t.Fatal(err)
	}
	const pair = "64496/4/edge-a/edge-b"
	if !next.ObservedAt.Equal(in.Now) || !next.Comparisons[pair].ObservedAt.Equal(before.Comparisons[pair].ObservedAt) ||
		len(next.Cohorts) != 1 || !next.DNSProofs["dns-a"].Verified {
		t.Fatalf("lost or refreshed prior evidence: %s", raw)
	}
	if retry, _, err := Advance(raw, in); retry != nil || err != nil {
		t.Fatalf("unchanged replay should not write: update=%s err=%v", retry, err)
	}
	in.Now = in.Now.Add(edgequality.PassiveASNInterval)
	in.DNSProofs["dns-a"] = DNSProof{Process: "dns-process", PodUID: "replacement-pod", ScopeKey: "global"}
	if _, result, err := Advance(raw, in); err != nil || result.DNSWireVerified != 0 || result.DNSVerified != 0 {
		t.Fatalf("replacement inherited old proof: %+v, err=%v", result, err)
	}
}

func TestAdvanceRejectsInvalidCheckpoint(t *testing.T) {
	for _, raw := range [][]byte{[]byte("{"), make([]byte, MaxBytes+1)} {
		if update, _, err := Advance(raw, AdvanceInput{}); update != nil || err == nil {
			t.Fatalf("invalid checkpoint admitted: len=%d err=%v", len(raw), err)
		}
	}
}
