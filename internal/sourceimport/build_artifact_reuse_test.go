package sourceimport

import (
	"context"
	"errors"
	"strings"
	"testing"

	"fugue/internal/testkit"
)

func TestBuildArtifactKeyBindsExecutedInputs(t *testing.T) {
	key := func(path, overlay string) string {
		ctx := t.Context()
		p := prepareBuilderMemory(ctx, BuilderPodPolicy{}, builderWorkloadProfileHeavy, builderMemoryConfiguration("dockerfile", defaultKanikoImage, defaultGitCloneImage, path, "recipe-hash", ".", []sourceOverlayFile{{RelativePath: "test", Content: overlay}}))
		return builderArtifactConfiguration(withBuilderEffectivePolicy(ctx, p, builderWorkloadProfileHeavy), "dockerfile")
	}
	t.Setenv("FUGUE_KANIKO_EXTRA_ARGS", "--build-arg=MODE=release --target=production")
	first := key("Dockerfile", "sensitive")
	if len(first) != 64 || first != key("Dockerfile", "sensitive") || strings.Contains(first, "sensitive") {
		t.Fatal("configuration must be a stable digest")
	}
	if first == key("Dockerfile", "other") || first == key("another/Dockerfile", "sensitive") {
		t.Fatal("changed overlay or path shared a build")
	}
	for _, args := range []string{"--build-arg=MODE=debug --target=production", "--build-arg=MODE=release --target=test", ""} {
		t.Setenv("FUGUE_KANIKO_EXTRA_ARGS", args)
		testkit.Require(t, first != key("Dockerfile", "sensitive"), "different build arguments reused")
	}
}

func TestSharedGitHubBuildChecksPinnedCheckoutBeforeSkippingExecution(t *testing.T) {
	ctx := t.Context()
	t.Setenv("POD_NAMESPACE", "local")
	guarded, reused := false, false
	ctx = WithBuildInputGuard(ctx, func(actual string) error {
		guarded = true
		if actual != "resolved" {
			return errors.New("commit changed")
		}
		return nil
	})
	ctx = WithBuildArtifactRecorder(ctx, func(context.Context, string, string, bool) error {
		t.Fatal("reused output registered a builder pod")
		return nil
	})
	ctx = WithBuildArtifactReuse(ctx, func(_ context.Context, configuration, ref string, build func() error) error {
		testkit.Require(t, guarded && configuration != "" && ref == "registry.example/apps/service:git-resolved-build-consumer", "guard or scoped output missing")
		reused = true
		return nil
	})
	testkit.WantErr(t, checkBuildInput(ctx, "moved"), "unverified checkout")
	testkit.NoErr(t, checkBuildInput(ctx, "resolved"))
	testkit.NoErr(t, buildAndPushDockerfileImage(ctx, dockerfileBuildRequest{RepoURL: "https://github.com/example/service", CommitSHA: "resolved", WorkloadProfile: builderWorkloadProfileHeavy, DockerfilePath: "Dockerfile", BuildRecipeDigest: "recipe", BuildContextDir: ".", ImageRef: "registry.example/apps/service:git-resolved-build-consumer"}))
	testkit.Require(t, reused, "dockerfile job bypassed shared build gate")
}
