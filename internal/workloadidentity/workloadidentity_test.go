package workloadidentity

import "testing"

func TestIssueAndParseRoundTrip(t *testing.T) {
	t.Parallel()

	token, err := Issue("signing-secret", Claims{
		TenantID:   "tenant_demo",
		ProjectID:  "project_demo",
		AppID:      "app_demo",
		Mode:       ModeChildManager,
		Generation: "generation_demo",
	})
	if err != nil {
		t.Fatalf("issue token: %v", err)
	}
	claims, err := Parse("signing-secret", token)
	if err != nil {
		t.Fatalf("parse token: %v", err)
	}
	if claims.TenantID != "tenant_demo" {
		t.Fatalf("expected tenant id tenant_demo, got %q", claims.TenantID)
	}
	if claims.ProjectID != "project_demo" {
		t.Fatalf("expected project id project_demo, got %q", claims.ProjectID)
	}
	if claims.AppID != "app_demo" {
		t.Fatalf("expected app id app_demo, got %q", claims.AppID)
	}
	if claims.Mode != ModeChildManager || claims.Generation != "generation_demo" {
		t.Fatal("workload policy binding did not survive the round trip")
	}
}

func TestParseRejectsWrongSigningKey(t *testing.T) {
	t.Parallel()

	token, err := Issue("signing-secret", Claims{
		TenantID:  "tenant_demo",
		ProjectID: "project_demo",
		AppID:     "app_demo", Mode: ModeSelf, Generation: "generation_demo",
	})
	if err != nil {
		t.Fatalf("issue token: %v", err)
	}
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
	if err != nil {
		t.Fatalf("issue first token: %v", err)
	}
	second, err := Issue("signing-secret", claims)
	if err != nil {
		t.Fatalf("issue second token: %v", err)
	}
	if first != second {
		t.Fatal("expected stable token for the same generation")
	}

	parsed, err := Parse("signing-secret", first)
	if err != nil {
		t.Fatalf("parse deterministic token: %v", err)
	}
	if parsed.Generation != claims.Generation {
		t.Fatal("unexpected credential generation")
	}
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
