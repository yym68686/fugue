package workloadidentity

import "testing"
import "fugue/internal/testkit"

func TestIssueAndParseRoundTrip(t *testing.T) {
	t.Parallel()

	token, err := Issue("signing-secret", Claims{
		TenantID:   "tenant_demo",
		ProjectID:  "project_demo",
		AppID:      "app_demo",
		Mode:       ModeChildManager,
		Generation: "generation_demo",
	})
	testkit.NoErrf(t, err, "issue token: %v", err)
	claims, err := Parse("signing-secret", token)
	testkit.NoErrf(t, err, "parse token: %v", err)
	testkit.Requiref(t, claims.TenantID == "tenant_demo", "expected tenant id tenant_demo, got %q", claims.TenantID)
	testkit.Requiref(t, claims.ProjectID == "project_demo", "expected project id project_demo, got %q", claims.ProjectID)
	testkit.Requiref(t, claims.AppID == "app_demo", "expected app id app_demo, got %q", claims.AppID)
	testkit.Require(t, !(claims.Mode != ModeChildManager || claims.Generation != "generation_demo"), "workload policy binding did not survive the round trip")
}

func TestParseRejectsWrongSigningKey(t *testing.T) {
	t.Parallel()

	token, err := Issue("signing-secret", Claims{
		TenantID:  "tenant_demo",
		ProjectID: "project_demo",
		AppID:     "app_demo", Mode: ModeSelf, Generation: "generation_demo",
	})
	testkit.NoErrf(t, err, "issue token: %v", err)
	if _, err := Parse("other-secret", token); err == nil {
		t.Fatal("expected parse with wrong signing key to fail")
	}
}

func TestIssueForSameGenerationIsDeterministic(t *testing.T) {
	t.Parallel()

	claims := Claims{
		TenantID:  "tenant_demo",
		ProjectID: "project_demo",
		AppID:     "app_demo",
		Mode:      ModeSelf, Generation: "generation_demo",
	}
	first, err := Issue("signing-secret", claims)
	testkit.NoErrf(t, err, "issue first token: %v", err)
	second, err := Issue("signing-secret", claims)
	testkit.NoErrf(t, err, "issue second token: %v", err)
	testkit.Require(t, first == second, "expected stable token for the same generation")

	parsed, err := Parse("signing-secret", first)
	testkit.NoErrf(t, err, "parse deterministic token: %v", err)
	testkit.Require(t, parsed.Generation == claims.Generation, "unexpected credential generation")
}

func TestIssueRequiresActiveAppPolicy(t *testing.T) {
	t.Parallel()
	active := Claims{TenantID: "tenant_demo", ProjectID: "project_demo", AppID: "app_demo", Mode: ModeSelf, Generation: "generation_demo"}
	for _, change := range []func(*Claims){
		func(c *Claims) { c.AppID = "" },
		func(c *Claims) { c.Mode = ModeDisabled },
		func(c *Claims) { c.Generation = "" },
	} {
		claims := active
		change(&claims)
		if _, err := Issue("signing-secret", claims); err == nil {
			t.Fatal("invalid policy issued an identity")
		}
	}
}
