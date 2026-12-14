package edgecontrol

import (
	"bytes"
	"encoding/json"
	"fugue/internal/testkit"
	"testing"
	"time"
)

func TestEncodePersistentGroupStateWithDigestMatchesStandardMarshal(t *testing.T) {
	t.Parallel()
	state := persistentGroupState{
		Schema:    persistentGroupStateSchemaV1,
		GroupID:   "edge-group-test",
		Revision:  42,
		Inventory: &GroupInventorySnapshot{Schema: GroupInventorySchemaV1, GroupID: "edge-group-test", Sequence: 3, Generation: "inv-3"},
		Ledger:    []GroupShadowLedgerEntry{{Schema: GroupShadowLedgerSchemaV1, GroupID: "edge-group-test", Sequence: 1, Status: GroupShadowStatusCompiled, BundleArchived: true, Authority: "none", RouteIntentGeneration: "route-1", BundleGeneration: "bundle-1", LastSuccessfulBundleGeneration: "bundle-1", InputDigest: "sha256:0000000000000000000000000000000000000000000000000000000000000001", RecordedAt: time.Unix(1700000000, 0).UTC()}},
	}
	state.Digest = "previous"
	state.Ledger[0].BundleGeneration = `escaped\<>&"digest":"` + persistentGroupStateDigestPlaceholder
	gotState := state
	gotBytes := testkit.Must(encodePersistentGroupStateWithDigest(&gotState))(t)
	wantState := state
	wantState.Digest = persistentGroupStateDigest(wantState)
	wantBytes := testkit.Must(json.Marshal(wantState))(t)
	testkit.Requiref(t, gotState.Digest == wantState.Digest, "digest mismatch: got %q want %q", gotState.Digest, wantState.Digest)
	testkit.Requiref(t, bytes.Equal(gotBytes, wantBytes), "encoded bytes differ:\ngot:  %s\nwant: %s", string(gotBytes), string(wantBytes))
}

// Archived rows retain their identity even when their bundles are gone.
// Measure the allocation cost of encoding a long-lived ledger.
func BenchmarkPersistentGroupLedgerEncoding(b *testing.B) {
	state := persistentGroupState{Schema: persistentGroupStateSchemaV1, GroupID: "edge-group-test", Revision: 42, Ledger: make([]GroupShadowLedgerEntry, 70000)}
	for i := range state.Ledger {
		state.Ledger[i] = GroupShadowLedgerEntry{Schema: GroupShadowLedgerSchemaV1, GroupID: state.GroupID, Sequence: uint64(i + 1), Status: GroupShadowStatusCompiled, BundleArchived: true, Authority: "none", RouteIntentGeneration: "route-1", BundleGeneration: "bundle-1", LastSuccessfulBundleGeneration: "bundle-1", InputDigest: persistentGroupStateDigestPlaceholder, RecordedAt: time.Unix(int64(i), 0).UTC()}
	}
	raw, err := encodePersistentGroupStateWithDigest(&state)
	if err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := encodePersistentGroupStateWithDigest(&state); err != nil {
			b.Fatal(err)
		}
	}
}
