package api

import (
	"bytes"
	"encoding/json"
	"testing"
)

func legacyMarshalCanonicalPhysicalEvidence(v any) ([]byte, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var generic any
	if err := dec.Decode(&generic); err != nil {
		return nil, err
	}
	return json.Marshal(generic)
}

func TestMarshalCanonicalPhysicalEvidenceMatchesLegacyByteForByte(t *testing.T) {
	receipt := historicalBoundReceiptFixture(t)
	want, err := legacyMarshalCanonicalPhysicalEvidence(receipt)
	if err != nil {
		t.Fatalf("legacy marshal: %v", err)
	}
	got, err := marshalCanonicalPhysicalEvidence(receipt)
	if err != nil {
		t.Fatalf("marshalCanonicalPhysicalEvidence: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("canonical bytes mismatch:\ngot:  %s\nwant: %s", string(got), string(want))
	}

	// Verify nested objects, arrays, escaped keys, numbers, booleans, nulls, and empty containers.
	samples := []string{
		`{"z":1,"a":{"d":true,"b":[3,{"y":"a\"b\\c","x":null},false,[]],"c":{}},"m":1.25e-4}`,
		`{"\u0062":1,"a":2,"c":[{"k2":"v2","k1":"v1"},{}]}`,
		`{"dup":1,"a":0,"dup":2}`,
	}
	for _, s := range samples {
		var generic any
		dec := json.NewDecoder(bytes.NewReader([]byte(s)))
		dec.UseNumber()
		if err := dec.Decode(&generic); err != nil {
			t.Fatalf("decode %s: %v", s, err)
		}
		wantBytes, err := json.Marshal(generic)
		if err != nil {
			t.Fatalf("marshal %s: %v", s, err)
		}
		gotBytes, err := canonicalizeJSONBytes([]byte(s))
		if err != nil {
			t.Fatalf("canonicalizeJSONBytes(%s): %v", s, err)
		}
		if !bytes.Equal(gotBytes, wantBytes) {
			t.Fatalf("sample %s mismatch:\ngot:  %s\nwant: %s", s, string(gotBytes), string(wantBytes))
		}
	}
}
