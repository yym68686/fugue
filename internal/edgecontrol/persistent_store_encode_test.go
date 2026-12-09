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
	mustNoErr(t, err)

	wantState := state
	wantState.Digest = persistentGroupStateDigest(wantState)
	wantBytes, err := json.Marshal(wantState)
	mustNoErr(t, err)

	testkit.Requiref(t, gotState.Digest == wantState.Digest, "digest mismatch: got %q want %q", gotState.Digest, wantState.Digest)
	testkit.Requiref(t, bytes.Equal(gotBytes, wantBytes), "encoded bytes differ:\ngot:  %s\nwant: %s", string(gotBytes), string(wantBytes))
}
