package declarativerelease

import (
	"bytes"
	"fugue/internal/testkit"
	"strings"
	"testing"
)

func boundAPIPlan(t *testing.T) Plan {
	t.Helper()
	registry := testRegistry()
	plan := testkit.Must(BuildPlan(registry, testSHA1, testSHA2, []string{"cmd/fugue-api/main.go", "deploy/releases/api/intent.json"}))(t)
	intent := Intent{APIVersion: IntentAPIVersion, Kind: IntentKind, Component: "api", Generation: 1, ExpectedPreviousPresent: true, ExpectedPreviousConfigSHA: testSHA1, ExpectedPreviousManifestSHA: testSHA1, ExpectedPreviousOCIRevision: testSHA1, ExpectedPreviousImageDigest: testDigest, Rollback: "previous-git-lkg"}
	bound := testkit.Must(BindIntents(registry, plan, map[string]Intent{"api": intent}, nil, nil))(t)
	return bound
}

func TestArtifactReceiptRequiresCompleteImmutableVerification(t *testing.T) {
	plan := boundAPIPlan(t)
	verification := RegistryVerification{
		Image:          "ghcr.io/example/fugue-api@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		IndexDigest:    "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		ManifestDigest: "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
		ConfigDigest:   "sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
		OCIRevision:    testSHA2, Platform: "linux/amd64",
		Verification: "registry_manifest_config_and_layer_get", BlobCount: 3, LayerProbeCount: 2, RequestCount: 8, TotalLayerBytes: 100,
	}
	receipt := testkit.Must(MaterializeArtifactReceipt(plan, "api", verification))(t)
	testkit.Requiref(t, !(!digestPattern.MatchString(receipt.ReceiptDigest) || receipt.ImmutableRef != verification.Image), "invalid artifact receipt: %+v", receipt)
	encoded := testkit.Must(CanonicalJSON(receipt))(t)
	testkit.NoErr(t, testkit.Err(DecodeArtifactReceipt(bytes.NewReader(encoded))), "decode materialized receipt")
	verification.Verification = "registry_manifest_config_get"
	testkit.WantErr(t, testkit.Err(MaterializeArtifactReceipt(plan, "api", verification)), "metadata-only verification was accepted for a new build")
}

func TestArtifactReceiptRejectsWrongRevisionAndRepository(t *testing.T) {
	plan := boundAPIPlan(t)
	verification := RegistryVerification{
		Image:          "ghcr.io/example/other@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		ManifestDigest: "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
		ConfigDigest:   "sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
		OCIRevision:    testSHA2, Platform: "linux/amd64", Verification: "registry_manifest_config_and_layer_get",
		BlobCount: 2, LayerProbeCount: 1, RequestCount: 5, TotalLayerBytes: 10,
	}
	testkit.WantErr(t, testkit.Err(MaterializeArtifactReceipt(plan, "api", verification)), "wrong repository was accepted")
	verification.Image = "ghcr.io/example/fugue-api@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	verification.OCIRevision = testSHA1
	testkit.WantErr(t, testkit.Err(MaterializeArtifactReceipt(plan, "api", verification)), "wrong OCI revision was accepted")
}

func TestBoundPlanRejectsRepeatedComponent(t *testing.T) {
	plan := boundAPIPlan(t)
	plan.Releases = append(plan.Releases, plan.Releases[0])
	if err := plan.ValidateBound(); err == nil || !strings.Contains(err.Error(), "repeats component") {
		t.Fatalf("repeated component was accepted: %v", err)
	}
}

func TestBoundPlanAllowsIndependentlyBuiltComponentArtifacts(t *testing.T) {
	plan := boundAPIPlan(t)
	second := plan.Releases[0]
	second.ComponentID = "api-secondary"
	second.IntentDigest = "sha256:" + strings.Repeat("e", 64)
	second.Concurrency = "fugue-production-api-secondary"
	second.Workload.Name = "fugue-fugue-api-secondary"
	second.Workload.Container = "api-secondary"
	second.Workload.FieldManager = "fugue-api-secondary-declarative"
	plan.Releases = append(plan.Releases, second)
	plan.PlanDigest = ""
	raw := testkit.Must(CanonicalJSON(plan))(t)
	plan.PlanDigest = digestOf(raw)
	mustNoErr(t, plan.ValidateBound())
	plan.Releases[1].Artifact.Repository = "ghcr.io/example/other"
	plan.Releases[1].Artifact.BuildPackage = "./cmd/other"
	plan.Releases[1].Artifact.Dockerfile = "Dockerfile.other"
	plan.PlanDigest = ""
	raw = testkit.Must(CanonicalJSON(plan))(t)
	plan.PlanDigest = digestOf(raw)
	mustNoErr(t, plan.ValidateBound())
}
