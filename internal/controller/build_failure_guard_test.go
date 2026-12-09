package controller

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"fugue/internal/buildadmission"
	"fugue/internal/model"
	"fugue/internal/sourceimport"
	"fugue/internal/testkit"
)

func TestPermanentBuildFailureSurvivesRestartAndChangedInputsResume(t *testing.T) {
	path := filepath.Join(t.TempDir(), "postgres-fixture")
	s := &Service{Store: newStoreTestDatabase(t, path)}
	mustNoErr(t, s.Store.Init())
	ctx := context.Background()
	app := model.App{ID: "app-fixture", TenantID: "tenant-fixture"}
	source := model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/service", CommitSHA: strings.Repeat("a", 40), BuildStrategy: model.AppBuildStrategyDockerfile, DockerfilePath: "Dockerfile"}
	spec := model.AppSpec{Env: map[string]string{"BUILD_MODE": "release"}}
	policy := sourceimport.EffectiveBuilderPolicy(sourceimport.BuilderPodPolicy{}, 6<<30)
	fingerprint := buildadmission.InputFingerprint(source, spec, policy)
	mustNoErr(t, s.buildAdmission().RecordPermanentFailure(ctx, app, "operation-fixture", fingerprint, &sourceimport.BuilderResourceFailure{Resource: "memory", LimitBytes: 6 << 30}))
	// A new controller instance reads the durable fact, not an in-memory cache.
	s = &Service{Store: newStoreTestDatabase(t, path)}
	ledger, err := s.buildAdmission().ReadFailureLedger(ctx, app)
	mustNoErr(t, err)
	var rejected *sourceimport.BuilderResourceFailure
	testkit.Require(t, !(!errors.As(buildadmission.CachedRejection(ledger, fingerprint), &rejected) || !rejected.Preflight), "identical inputs were not rejected", ledger)
	for _, change := range []string{"commit", "configuration", "quota", "policy"} {
		src, config, nextPolicy := source, spec, policy
		switch change {
		case "commit":
			src.CommitSHA = strings.Repeat("b", 40)
		case "configuration":
			src.DockerfilePath = "Dockerfile.release"
		case "quota":
			nextPolicy = sourceimport.EffectiveBuilderPolicy(sourceimport.BuilderPodPolicy{}, 8<<30)
		case "policy":
			nextPolicy.HeavyEphemeralLimitCeiling = "32Gi"
		}
		next := buildadmission.InputFingerprint(src, config, nextPolicy)
		testkit.Require(t, !(next == fingerprint || buildadmission.CachedRejection(ledger, next) != nil || !buildadmission.PolicyChangedSinceFailure(ledger, model.Operation{ID: "operation-fixture"}, next)), "changed inputs could not resume", change)
	}
	other, err := s.buildAdmission().ReadFailureLedger(ctx, model.App{ID: app.ID, TenantID: "different-tenant"})
	testkit.Require(t, !(err != nil || len(other.Failures) != 0), "failure history crossed tenant scope", other, err)
}
