package observability

import (
	"fugue/internal/testkit"
	"strings"
	"testing"
)

func TestMetricLabelPolicy(t *testing.T) {
	testkit.Require(t, !(!IsAllowedMetricLabel("app_id") || !IsAllowedMetricLabel("status_class")), "expected low-cardinality labels to be allowed")
	for _, key := range []string{"trace_id", "request_id", "email", "Authorization", "database_url"} {
		testkit.Requiref(t, IsDeniedMetricLabel(key), "expected %s to be denied", key)
		testkit.Requiref(t, !IsAllowedMetricLabel(key), "expected %s not to be allowed", key)
	}
}

func TestSanitizeSummaryFieldsDropsSecretsAndCapsOutput(t *testing.T) {
	fields := map[string]string{
		"type":          "interactive",
		"target":        "search",
		"Authorization": "Bearer secret",
		"cookie":        "session=secret",
		"empty":         "",
	}
	clean, warnings := SanitizeSummaryFields(fields, SummaryPolicy{MaxFields: 2, MaxKeyBytes: 16, MaxValueBytes: 32})
	testkit.Requiref(t, len(clean) == 2, "expected two safe fields, got %+v", clean)
	if _, ok := clean["Authorization"]; ok {
		t.Fatalf("secret field was not dropped: %+v", clean)
	}
	testkit.Require(t, len(warnings) != 0, "expected warnings for dropped secret fields")
}

func TestRedactFieldsPreservesShape(t *testing.T) {
	redacted := RedactFields(map[string]string{
		"status":       "ok",
		"access_token": "secret",
	})
	testkit.Requiref(t, redacted["status"] == "ok", "expected status to be preserved, got %+v", redacted)
	testkit.Requiref(t, redacted["access_token"] == "[REDACTED]", "expected token to be redacted, got %+v", redacted)
}

func TestRedactTextMasksCommonSecretAssignments(t *testing.T) {
	clean, changed := RedactText("status=ok authorization=BearerSecret token=my-token database_url=postgres://user:pass@host/db")
	testkit.Require(t, changed, "expected text to be redacted")
	for _, leaked := range []string{"BearerSecret", "my-token", "postgres://user:pass@host/db"} {
		testkit.Requiref(t, !strings.Contains(clean, leaked), "secret %q leaked in %q", leaked, clean)
	}
}
