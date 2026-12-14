package edgecontrol

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fugue/internal/testkit"
	"io"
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
	gotBytes, size, err := encodePersistentGroupStateWithDigest(&gotState, false)
	testkit.NoErr(t, err)
	wantState := state
	wantState.Digest = persistentGroupStateDigest(wantState)
	wantBytes := testkit.Must(json.Marshal(wantState))(t)
	testkit.Requiref(t, gotState.Digest == wantState.Digest, "digest mismatch: got %q want %q", gotState.Digest, wantState.Digest)
	testkit.Requiref(t, bytes.Equal(gotBytes, wantBytes), "encoded bytes differ:\ngot:  %s\nwant: %s", string(gotBytes), string(wantBytes))
	testkit.Equal(t, size, len(wantBytes))
	compressed, expanded, err := encodePersistentGroupStateWithDigest(&gotState, true)
	testkit.NoErr(t, err)
	reader := testkit.Must(gzip.NewReader(bytes.NewReader(compressed)))(t)
	decoded := testkit.Must(io.ReadAll(reader))(t)
	testkit.NoErr(t, reader.Close())
	testkit.Equal(t, expanded, len(wantBytes))
	if !bytes.Equal(decoded, wantBytes) {
		t.Fatal("compressed state changed the canonical JSON or digest")
	}
}

func TestGroupStatePrefixPreservesSplitTrailer(t *testing.T) {
	const body = `{"schema":"example","revision":11`
	for chunk := 1; chunk <= len(body+groupStateTrailer); chunk++ {
		var out bytes.Buffer
		w := groupStatePrefix{dst: &out}
		payload := []byte(body + groupStateTrailer)
		for len(payload) > 0 {
			n := min(chunk, len(payload))
			written, err := w.Write(payload[:n])
			testkit.NoErr(t, err)
			testkit.Equal(t, written, n)
			payload = payload[n:]
		}
		if out.String() != body || string(w.tail) != groupStateTrailer || w.size != len(body+groupStateTrailer) {
			t.Fatalf("chunk %d: prefix %q, trailer %q, bytes %d", chunk, out.String(), w.tail, w.size)
		}
	}
}

func TestGroupStatePrefixRejectsOversizedStateBeforeWriting(t *testing.T) {
	var out bytes.Buffer
	w := groupStatePrefix{dst: &out, size: maxDecodedPersistentGroupStateBytes - len(persistentGroupStateDigestPlaceholder) + 1}
	if n, err := w.Write([]byte("extra")); err == nil || n != 0 || out.Len() != 0 {
		t.Fatalf("oversized state reached the compressor: wrote %d, err %v", n, err)
	}
}

// Archived rows retain their identity even when their bundles are gone.
// Measure the allocation cost of encoding a long-lived ledger.
func BenchmarkPersistentGroupLedgerEncoding(b *testing.B) {
	state := persistentGroupState{Schema: persistentGroupStateSchemaV1, GroupID: "edge-group-test", Revision: 42, Ledger: make([]GroupShadowLedgerEntry, 70000)}
	for i := range state.Ledger {
		state.Ledger[i] = GroupShadowLedgerEntry{Schema: GroupShadowLedgerSchemaV1, GroupID: state.GroupID, Sequence: uint64(i + 1), Status: GroupShadowStatusCompiled, BundleArchived: true, Authority: "none", RouteIntentGeneration: "route-1", BundleGeneration: "bundle-1", LastSuccessfulBundleGeneration: "bundle-1", InputDigest: persistentGroupStateDigestPlaceholder, RecordedAt: time.Unix(int64(i), 0).UTC()}
	}
	_, size, err := encodePersistentGroupStateWithDigest(&state, true)
	testkit.NoErr(b, err)
	b.SetBytes(int64(size))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _, err := encodePersistentGroupStateWithDigest(&state, true)
		testkit.NoErr(b, err)
	}
}
