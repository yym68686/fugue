package api

import (
	"bytes"
	"encoding/json"
	"fugue/internal/testkit"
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
	mustNoErr(t, err)
	got, err := marshalCanonicalPhysicalEvidence(receipt)
	mustNoErr(t, err)
	testkit.Requiref(t, bytes.Equal(got, want), "canonical bytes mismatch:\ngot:  %s\nwant: %s", string(got), string(want))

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
		mustNoErr(t, dec.Decode(&generic))
		wantBytes, err := json.Marshal(generic)
		mustNoErr(t, err)
		gotBytes, err := canonicalizeJSONBytes([]byte(s))
		mustNoErr(t, err)
		testkit.Requiref(t, bytes.Equal(gotBytes, wantBytes), "sample %s mismatch:\ngot:  %s\nwant: %s", s, string(gotBytes), string(wantBytes))
	}
}
