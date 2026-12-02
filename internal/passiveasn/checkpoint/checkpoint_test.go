package checkpoint

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestLegacyCheckpointRoundTrip(t *testing.T) {
	// This was written by the API before the checkpoint type moved. Unlike
	// the nested publication, the proof fields used default Go JSON names.
	const legacy = `{
	  "cohort_exploration":true,
	  "mapping":"retained-mapping",
	  "comparisons":{},
	  "cohorts":[{"prefix":"192.0.2.0/24","asn":64496}],
	  "observed_at":"2026-01-01T01:00:00Z",
	  "dns_proofs":{"dns-a":{"Process":"daemon-a","PodUID":"pod-a","ScopeKey":"global","Publication":{"artifact_id":"dns-artifact","release_set_id":"set-a","fencing_token":7},"WireVerified":true,"Verified":false}},
	  "fleet_live_windows":{"4":[{"at":"2026-01-01T01:00:00Z","ranks":[],"bindings":[]},{"at":"2026-01-01T00:50:00Z","ranks":[],"bindings":[]}]}
	}`
	var state State
	if err := json.Unmarshal([]byte(legacy), &state); err != nil {
		t.Fatal(err)
	}
	if proof := state.DNSProofs["dns-a"]; proof.Process != "daemon-a" || proof.Publication.FencingToken != 7 || !proof.WireVerified || proof.Verified ||
		len(state.Cohorts) != 1 || state.Cohorts[0].ASN != 64496 || len(state.FleetLive) != 1 {
		t.Fatalf("legacy evidence did not decode: %+v", state)
	}
	raw, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	var want, got map[string]any
	if err := json.Unmarshal([]byte(legacy), &want); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("checkpoint format changed: got %s", raw)
	}
}
