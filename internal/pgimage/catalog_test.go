package pgimage

import "testing"
import "fugue/internal/testkit"

func TestCatalogRequiresExactVerifiedImmutableTarget(t *testing.T) {
	c := testkit.Must(ApprovedCatalog())(t)
	if got, err := Target(""); err != nil || got != c.DefaultImage {
		t.Fatalf("default target: %s %v", got, err)
	}
	for _, image := range []string{"postgres:latest", "registry.invalid/pg@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", c.PostgresBase} {
		testkit.WantErrf(t, testkit.Err(Target(image)), "unverified image accepted: %s", image)
	}
}
