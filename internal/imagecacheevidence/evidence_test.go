package imagecacheevidence

import "testing"
import "fugue/internal/testkit"

func TestNormalizeGraphEvidenceIsBounded(t *testing.T) {
	t.Parallel()
	testkit.Equal(t, NormalizeGraphStatus(" INCOMPLETE "), GraphStatusIncomplete)
	for _, value := range []string{"", "complete"} {
		testkit.Equal(t, NormalizeGraphStatus(value), GraphStatusComplete)
	}
	for _, value := range []string{"unknown", "/var/lib/fugue/cache"} {
		testkit.Equal(t, NormalizeGraphStatus(value), GraphStatusIncomplete)
	}
	for _, reason := range []string{ReasonMissingBlob, ReasonMissingChildManifest} {
		testkit.Equal(t, NormalizeGraphFailureReason(" "+reason+" "), reason)
	}
	for _, value := range []string{"", "missing_manifest", "/var/lib/fugue/cache/blob", "status=404 body=registry response"} {
		testkit.Equal(t, NormalizeGraphFailureReason(value), "", "unbounded reason")
	}
}
