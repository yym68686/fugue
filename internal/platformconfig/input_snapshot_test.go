package platformconfig

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"fugue/internal/testkit"
	"strings"
	"testing"
)

// Keep the original v1 canonicalizer as an independent compatibility oracle.
func legacyCanonicalPhysicalEvidence(raw json.RawMessage) (json.RawMessage, error) {
	if !json.Valid(raw) {
		return nil, errors.New("invalid physical evidence JSON")
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var value any
	if err := d.Decode(&value); err != nil {
		return nil, err
	}
	return json.Marshal(value)
}

func legacyEvidenceSnapshot(snapshot RuntimeSnapshot) ([]byte, error) {
	snapshot.DNSSelections = append([]DNSSelectionObservation(nil), snapshot.DNSSelections...)
	for i := range snapshot.DNSSelections {
		fact := &snapshot.DNSSelections[i]
		for _, raw := range []*json.RawMessage{&fact.RetainedPhysicalEvidence, &fact.PhysicalEvidence} {
			if len(*raw) == 0 {
				continue
			}
			canonical, err := legacyCanonicalPhysicalEvidence(*raw)
			if err != nil {
				return nil, err
			}
			*raw = canonical
		}
	}
	return json.Marshal(snapshot)
}

func FuzzRuntimeSnapshotPhysicalEvidenceV1(f *testing.F) {
	for _, raw := range []string{
		` {"z":[-0,9007199254740993,1e+10000],"a":"<&\u2028","a":"last","\u0061":"last again"} ` + "\t\r\n",
		"null", "false", "[]", "{},", `{} {}`, "1\v", "1\u00a0", `1e`, `{"a":`, "\"\xff\"", "", "  ",
	} {
		f.Add([]byte(raw), []byte(raw))
		f.Add([]byte(raw), []byte(`{"result":true}`))
		f.Add([]byte(raw), []byte(nil))
	}
	f.Fuzz(func(t *testing.T, physical, retained []byte) {
		snapshot := RuntimeSnapshot{DNSSelections: []DNSSelectionObservation{{
			NodeID: "test-dns", SourceDigest: "sha256:" + strings.Repeat("a", 64), PhysicalEvidence: physical, RetainedPhysicalEvidence: retained,
		}}}
		// The same claimed digest would not justify reusing distinct evidence.
		beforePhysical, beforeRetained := bytes.Clone(physical), bytes.Clone(retained)
		want, wantErr := legacyEvidenceSnapshot(snapshot)
		got, err := EncodeRuntimeSnapshot(snapshot)
		var out bytes.Buffer
		writeErr := WriteRuntimeSnapshot(&out, snapshot)
		if wantErr != nil {
			testkit.Require(t, !(err == nil || writeErr == nil), "invalid evidence accepted")
		} else {
			testkit.Require(t, !(err != nil || writeErr != nil || !bytes.Equal(got, want) || !bytes.Equal(out.Bytes(), want)), "changed v1 encoding", err, writeErr)
			sum := sha256.Sum256(want)
			digest, err := RuntimeSnapshotDigest(snapshot)
			testkit.Require(t, !(err != nil || digest != "sha256:"+hex.EncodeToString(sum[:])), "changed v1 digest", err)
		}
		fact := snapshot.DNSSelections[0]
		testkit.Require(t, !(!bytes.Equal(beforePhysical, fact.PhysicalEvidence) || !bytes.Equal(beforeRetained, fact.RetainedPhysicalEvidence)), "modified input evidence")
	})
}

func BenchmarkRuntimeSnapshotPairedEvidence(b *testing.B) {
	candidates := strings.Repeat(`{"weight":21,"address":"192.0.2.1","proofs":[{"latency_ms":10,"path":"edge.example.test"}]},`, 99)
	snapshot := RuntimeSnapshot{}
	for i := range 32 {
		raw := json.RawMessage(fmt.Sprintf(`{"snapshot":{"candidates":[%s{}]},"result":{"label":"host-%d"}}`, candidates, i))
		snapshot.DNSSelections = append(snapshot.DNSSelections, DNSSelectionObservation{PhysicalEvidence: raw, RetainedPhysicalEvidence: bytes.Clone(raw)})
	}
	for _, test := range []struct {
		name string
		fn   func(RuntimeSnapshot) ([]byte, error)
	}{{"previous", legacyEvidenceSnapshot}, {"paired", EncodeRuntimeSnapshot}} {
		b.Run(test.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := test.fn(snapshot); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestCanonicalPhysicalEvidenceCacheHitCloneIsolationAndInvalidRejection(t *testing.T) {
	var cache canonicalEvidenceCache

	canonicalRaw := json.RawMessage(`{"a":1,"b":"ok"}`)
	canonicalSum := sha256.Sum256(canonicalRaw)
	if _, ok := cache.lookup(canonicalSum, canonicalRaw); ok {
		t.Fatal("expected cold cache miss for canonical input")
	}
	cache.store(canonicalSum, canonicalRaw, canonicalRaw)
	gotCanonical, ok := cache.lookup(canonicalSum, canonicalRaw)
	testkit.Requiref(t, !(!ok || !bytes.Equal(gotCanonical, canonicalRaw)), "expected canonical cache hit, got ok=%v bytes=%q", ok, gotCanonical)

	nonCanonicalRaw := json.RawMessage(` { "b" : "ok" , "a" : 1 } `)
	nonCanonicalSum := sha256.Sum256(nonCanonicalRaw)
	rewritten := []byte(`{"a":1,"b":"ok"}`)
	cache.store(nonCanonicalSum, nonCanonicalRaw, rewritten)
	rewritten[0] = 'X' // Mutating caller slice after store must not poison cache.

	hit1, ok := cache.lookup(nonCanonicalSum, nonCanonicalRaw)
	testkit.Requiref(t, !(!ok || string(hit1) != `{"a":1,"b":"ok"}`), "expected rewritten cache hit, got ok=%v bytes=%q", ok, hit1)
	hit1[0] = 'Y' // Mutating returned slice must not poison subsequent lookups.
	hit2, ok := cache.lookup(nonCanonicalSum, nonCanonicalRaw)
	testkit.Requiref(t, !(!ok || string(hit2) != `{"a":1,"b":"ok"}`), "cache returned aliased slice after mutation: ok=%v bytes=%q", ok, hit2)

	// End-to-end canonicalPhysicalEvidence: canonical hit, non-canonical hit + clone isolation, invalid rejected & uncached.
	canonicalInput := json.RawMessage(`{"alpha":1,"beta":[true,"cache-test"]}`)
	got1, err := canonicalPhysicalEvidence(canonicalInput)
	testkit.Requiref(t, !(err != nil || !bytes.Equal(got1, canonicalInput)), "first canonicalPhysicalEvidence(canonical) = %q, %v", got1, err)
	got2, err := canonicalPhysicalEvidence(canonicalInput)
	testkit.Requiref(t, !(err != nil || !bytes.Equal(got2, canonicalInput)), "second canonicalPhysicalEvidence(canonical) = %q, %v", got2, err)

	nonCanonicalInput := json.RawMessage(`{ "beta" : [ true, "cache-test" ], "alpha" : 1 }`)
	rew1, err := canonicalPhysicalEvidence(nonCanonicalInput)
	testkit.Requiref(t, !(err != nil || string(rew1) != string(canonicalInput)), "first canonicalPhysicalEvidence(non-canonical) = %q, %v", rew1, err)
	rew1[0] = 'Z'
	rew2, err := canonicalPhysicalEvidence(nonCanonicalInput)
	testkit.Requiref(t, !(err != nil || string(rew2) != string(canonicalInput)), "second canonicalPhysicalEvidence(non-canonical) = %q, %v", rew2, err)

	for _, invalid := range []json.RawMessage{
		json.RawMessage(`{"a":`),
		json.RawMessage(`{} {}`),
		json.RawMessage(`{"a":1},`),
	} {
		sum := sha256.Sum256(invalid)
		if _, err := canonicalPhysicalEvidence(invalid); err == nil {
			t.Fatalf("invalid JSON %q was accepted", invalid)
		}
		if _, cached := physicalEvidenceCanonicalCache.lookup(sum, invalid); cached {
			t.Fatalf("invalid JSON %q was stored in cache", invalid)
		}
		if _, err := canonicalPhysicalEvidence(invalid); err == nil {
			t.Fatalf("invalid JSON %q was accepted on repeat call", invalid)
		}
	}
}
