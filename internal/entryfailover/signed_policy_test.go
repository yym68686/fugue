package entryfailover

import (
	"crypto/ed25519"
	"encoding/json"
	"fugue/internal/testkit"
	"testing"
)

func TestSignedPolicyRejectsScopeAndModeTampering(t *testing.T) {
	pub, priv := testkit.Must2(ed25519.GenerateKey(nil))(t)
	s := testkit.Must(Sign(testPolicy(), "operator", priv))(t)
	keys := map[string]ed25519.PublicKey{"operator": pub}
	testkit.NoErr(t, s.Verify(keys))
	raw := testkit.Must(json.Marshal(s))(t)
	testkit.NoErr(t, testkit.Err(ParseSignedPolicy(raw, keys)))
	s.Policy.Mode = "automatic"
	testkit.Require(t, s.Verify(keys) != nil, "unsigned mode escalation accepted")
	s.Policy.Mode = "shadow"
	s.Policy.Hostnames[1] = "other.example.test"
	testkit.Require(t, s.Verify(keys) != nil, "unsigned scope expansion accepted")
}
