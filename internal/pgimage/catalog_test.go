package pgimage

import "testing"
import "fugue/internal/testkit"

func TestCatalogRequiresExactVerifiedImmutableTarget(t *testing.T) {
	c, err := ApprovedCatalog()
	testkit.NoErr(t, err)
	if got, err := Target(""); err != nil || got != c.DefaultImage {
		t.Fatalf("default target: %s %v", got, err)
	}
	for _, image := range []string{"postgres:latest", "registry.invalid/pg@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", c.PostgresBase} {
		if _, err := Target(image); err == nil {
			t.Fatalf("unverified image accepted: %s", image)
		}
	}
}
