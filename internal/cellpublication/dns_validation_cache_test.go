package cellpublication

import (
	"fugue/internal/testkit"
	"testing"

	"fugue/internal/testfixture/celldns"
)

func TestDNSPureValidationReuseDoesNotCacheTrust(t *testing.T) {
	a := celldns.Compile(t, celldns.TransitionRequest(t)).DNSArtifact
	keys := celldns.Keys()
	for i := 0; i < 2; i++ {
		testkit.NoErr(t, testkit.Err(VerifyDNSArtifact(a, keys)))
	}
	revoked := celldns.Keys()
	revoked.RevokedKeyIDs = map[string]struct{}{keys.PrimaryKeyID: {}}
	testkit.WantErr(t, testkit.Err(VerifyDNSArtifact(a, revoked)), "warm configuration validation bypassed revoked signing key")
	previous := a.Content["previous_traffic_publication"].(map[string]any)
	previous["route"].(map[string]any)["provenance"].(map[string]any)["signature"] = "forged"
	testkit.WantErr(t, testkit.Err(VerifyDNSArtifact(a, keys)), "warm configuration validation bypassed predecessor signature")
}
