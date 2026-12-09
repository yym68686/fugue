package staticedgecontract

import (
	"crypto/ed25519"
	"encoding/json"
	"fugue/internal/testkit"
	"testing"
)

func TestBundleDigestAndSignatureRoundTrip(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(nil)
	b := Bundle{Schema: SchemaV1, EdgeID: "edge-test", Role: "edge", Generation: 7, Mode: "serving", CaddyConfig: json.RawMessage(`{"apps":{}}`), HealthChecks: []string{"health"}, SigningKeyID: "key-1"}
	if e := SignBundle(&b, priv, "key-1"); e != nil {
		t.Fatal(e)
	}
	if e := VerifyBundle(b, pub); e != nil {
		t.Fatal(e)
	}
	b.SigningKeyID = "other"
	testkit.Require(t, VerifyBundle(b, pub) != nil, "key id was not signed")
	b.SigningKeyID = "key-1"
	b.Generation++
	testkit.Require(t, VerifyBundle(b, pub) != nil, "tamper accepted")
}
func TestStrictJSON(t *testing.T) {
	for _, raw := range []string{`{"edge_id":"a","edge_id":"b"}`, `{} {}`, `{"unknown":1}`} {
		var b Bundle
		testkit.Requiref(t, StrictJSON([]byte(raw), &b) != nil, "accepted %s", raw)
	}
	a, _ := CanonicalJSON([]byte(`{ "n":9007199254740993,"x":1 }`))
	b, _ := CanonicalJSON([]byte(`{"x":1,"n":9007199254740993}`))
	testkit.Require(t, string(a) == string(b), "canonicalization differs")
}
