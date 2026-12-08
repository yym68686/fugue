package edgecontrol

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"
)

func TestEncodePersistentGroupStateWithDigestMatchesStandardMarshal(t *testing.T) {
	t.Parallel()
	state := persistentGroupState{
		Schema:   persistentGroupStateSchemaV1,
		GroupID:  "edge-group-test",
		Revision: 42,
		Inventory: &GroupInventorySnapshot{
			Schema:     GroupInventorySchemaV1,
			GroupID:    "edge-group-test",
			Sequence:   3,
			Generation: "inv-3",
		},
		Ledger: []GroupShadowLedgerEntry{
			{
				Schema:                         GroupShadowLedgerSchemaV1,
				GroupID:                        "edge-group-test",
				Sequence:                       1,
				Status:                         GroupShadowStatusCompiled,
				BundleArchived:                 true,
				Authority:                      "none",
				RouteIntentGeneration:          "route-1",
				BundleGeneration:               "bundle-1",
				LastSuccessfulBundleGeneration: "bundle-1",
				InputDigest:                    "sha256:0000000000000000000000000000000000000000000000000000000000000001",
				RecordedAt:                     time.Unix(1700000000, 0).UTC(),
			},
		},
	}

	gotState := state
	gotBytes, err := encodePersistentGroupStateWithDigest(&gotState)
	if err != nil {
		t.Fatalf("encodePersistentGroupStateWithDigest: %v", err)
	}

	wantState := state
	wantState.Digest = persistentGroupStateDigest(wantState)
	wantBytes, err := json.Marshal(wantState)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}

	if gotState.Digest != wantState.Digest {
		t.Fatalf("digest mismatch: got %q want %q", gotState.Digest, wantState.Digest)
	}
	if !bytes.Equal(gotBytes, wantBytes) {
		t.Fatalf("encoded bytes differ:\ngot:  %s\nwant: %s", string(gotBytes), string(wantBytes))
	}
}
