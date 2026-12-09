package model

import (
	"fugue/internal/testkit"
	"strings"
	"testing"
)

func TestSlugifyFallsBackToItem(t *testing.T) {
	t.Parallel()

	testkit.Equal(t, Slugify(""), "item", "expected blank slug to fall back to item, got")
}

func TestSlugifyOptionalReturnsEmptyForBlankOrNonAlphaNumericInput(t *testing.T) {
	t.Parallel()

	cases := []string{"", "   ", "---", "!!!"}
	for _, input := range cases {
		testkit.Equal(t, SlugifyOptional(input), "", "expected optional slug")
	}
}

func TestDNS1035LabelPrefixesNumericNames(t *testing.T) {
	t.Parallel()

	cases := map[string]string{"001-fugue-oiuhu89": "app-001-fugue-oiuhu89", "abc-123": "abc-123", "---": "app"}
	for input, want := range cases {
		if got := DNS1035Label(input, "app"); got != want {
			t.Fatalf("expected DNS-1035 label %q -> %q, got %q", input, want, got)
		}
	}
	testkit.Equal(t, DNS1035Label("001-fugue-oiuhu89", "123"), "app-001-fugue-oiuhu89", "expected invalid fallback prefix to fall back to app, got")
}

func TestDNS1035LabelTruncatesWithoutTrailingDash(t *testing.T) {
	t.Parallel()

	got := DNS1035Label("1-"+strings.Repeat("a", 80), "service")
	testkit.Requiref(t, len(got) <= 63, "expected DNS-1035 label to be at most 63 chars, got %d", len(got))
	testkit.Requiref(t, got[len(got)-1] != '-', "expected DNS-1035 label not to end with dash, got %q", got)
	testkit.Requiref(t, got[:8] == "service-", "expected numeric label to use service prefix, got %q", got)
}

func TestNormalizePostgresServiceNameCanonicalizesMixedCase(t *testing.T) {
	t.Parallel()

	testkit.Equal(t, NormalizePostgresServiceName("MecGod", "fallback-postgres"), "mecgod", "expected mixed-case postgres service name to normalize to mecgod, got")
	testkit.Equal(t, NormalizePostgresServiceName("", "Example-Postgres"), "example-postgres", "expected fallback postgres service name to be canonicalized, got")
}

func TestImageDigestFromReferenceParsesFugueMirrorTags(t *testing.T) {
	t.Parallel()

	got := ImageDigestFromReference("registry.fugue.internal:5000/fugue-apps/index-docker-io-acme-web:image-2fb05ebe4e37")
	testkit.Requiref(t, got == "sha256:2fb05ebe4e37", "expected fugue mirror digest prefix, got %q", got)
	testkit.Equal(t, ImageDigestFromReference("registry.example/web:image-not-a-digest"), "", "expected non-digest image tag to stay empty, got")
}

func TestImageDigestsMatchAllowsFugueMirrorPrefix(t *testing.T) {
	t.Parallel()

	current := ImageDigestFromReference("registry.fugue.internal:5000/fugue-apps/index-docker-io-acme-web:image-2fb05ebe4e37")
	expected := "sha256:2fb05ebe4e3768bd79206ee4c3cd768fc4270f0d881f648f75b13f2889cdd1d0"
	testkit.Requiref(t, ImageDigestsMatch(current, expected), "expected digest prefix %q to match full digest %q", current, expected)
	testkit.Require(t, !ImageDigestsMatch("sha256:aaaaaaaaaaaa", expected), "unexpected digest prefix match")
}
