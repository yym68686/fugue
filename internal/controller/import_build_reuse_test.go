package controller

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"fugue/internal/config"
	"fugue/internal/controller/internal/githubsync"
	"fugue/internal/model"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/sourceimport"
	"fugue/internal/store"
	"fugue/internal/testkit"
	"io"
	"log"
	"strings"
	"testing"
	"time"
)

func TestGitHubSyncReusesVerifiedBuildAfterDeployAdmissionFailure(t *testing.T) {
	for _, scenario := range []string{"verified", "billing-restored", "missing-blob", "digest-changed", "inputs-changed"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := context.Background()
			state := newStoreTestDatabase(t, "")
			tenant := mustCreateTenant(t, state, "Tenant")
			project := mustCreateProject(t, state, tenant.ID, "service", "")
			source := model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/service", RepoBranch: "main", CommitSHA: "previous", BuildStrategy: model.AppBuildStrategyDockerfile}
			app, err := state.CreateImportedApp(tenant.ID, project.ID, "service", "", model.AppSpec{Image: "registry.example/service:previous", Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID, Env: map[string]string{"BUILD_MODE": "release"}}, source, model.AppRoute{})
			mustNoErr(t, err)
			svc := &Service{Store: state, Config: config.ControllerConfig{GitHubSyncTimeout: time.Second, ImageStoreMode: "distributed"}, Logger: log.New(io.Discard, "", 0), latestGitHubCommit: func(context.Context, string, string, string) (string, string, error) { return "next", "main", nil }}
			digest := "sha256:" + strings.Repeat("a", 64)
			verified := func(_ context.Context, endpoint, ref string) (destinationImageCacheVerification, error) {
				repo, target, ok := managedImageRepoTarget(ref)
				testkit.Require(t, ok, "invalid ref", ref)
				return destinationImageCacheVerification{Repo: repo, Target: target, Available: true, CanonicalDigest: digest, ReferencedBlobs: []string{"sha256:" + strings.Repeat("b", 64)}, ReferencedBlobBytes: 128}, nil
			}
			svc.verifyDestinationImageCache = verified
			source.CommitSHA = "next"
			originalSpec := cloneImportSpec(app.Spec)
			fingerprint := importBuildReuseFingerprint(source, originalSpec, svc.effectiveImportBuilderPolicy(svc.importBuilderMemoryCeilingBytes(tenant.ID)))
			var saved model.Operation
			for i := 0; i < 3; i++ {
				op := testkit.Must(state.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeImport, RequestedByType: model.ActorTypeBootstrap, RequestedByID: model.OperationRequestedByGitHubSyncController, DesiredSource: &source, DesiredSpec: &originalSpec}))(t)
				op = queuetest.MustStart(t, state.OperationQueue(), op)
				if i == 2 {
					finalSpec := cloneImportSpec(originalSpec)
					finalSpec.Image = "registry.example/service:build"
					if scenario == "billing-restored" {
						resources := model.DefaultManagedAppResources()
						finalSpec.Resources = &resources
					}
					finalSource := source
					finalSource.ResolvedImageRef = finalSpec.Image
					op = testkit.Must(state.RecordImportBuildResult(op, finalSpec, finalSource, &finalSource))(t)
					saved = op
					mustNoErr(t, svc.saveImportBuildLocator(ctx, app, op, fingerprint, importImageDestination{CacheEndpoint: "http://192.0.2.10:5000"}))
				}
				mustNoErr(t, svc.finishManagedAttempt(ctx, op, fmt.Errorf("resource admission: %w", store.ErrBillingBalanceDepleted)))
			}
			if scenario == "billing-restored" {
				testkit.NoErr(t, testkit.Err(state.SetTenantBillingBalance(tenant.ID, 0, map[string]string{"note": "fixture depleted"})))
				for i := 0; i < 2; i++ {
					mustNoErr(t, svc.syncGitHubApps(ctx))
				}
				ops, _ := state.ListOperations("", true)
				testkit.Require(t, len(ops) == 3, "unfunded release built again", len(ops))
				testkit.NoErr(t, testkit.Err(state.TopUpTenantBilling(tenant.ID, 1000, "fund saved release")))
			}
			switch scenario {
			case "missing-blob":
				svc.verifyDestinationImageCache = func(context.Context, string, string) (destinationImageCacheVerification, error) {
					return destinationImageCacheVerification{}, errors.New("blob unavailable")
				}
			case "digest-changed":
				digest = "sha256:" + strings.Repeat("c", 64)
			case "inputs-changed":
				fingerprint = importBuildReuseFingerprint(source, model.AppSpec{Env: map[string]string{"BUILD_MODE": "debug"}}, sourceimport.BuilderPodPolicy{})
				reused, err := svc.reusableGitHubBuild(ctx, app, fingerprint)
				testkit.Require(t, !(err != nil || reused != nil), "reused changed input", reused, err)
				return
			}
			mustNoErr(t, svc.syncGitHubApps(ctx))
			ops, err := state.ListOperations("", true)
			mustNoErr(t, err)
			if scenario != "verified" && scenario != "billing-restored" {
				testkit.Require(t, len(ops) == 3, "failed verification queued work", len(ops))
				return
			}
			testkit.Require(t, len(ops) == 4, "saved build did not resume", len(ops))
			queued := ops[3]
			testkit.Require(t, !(queued.Type != model.OperationTypeDeploy || !strings.HasSuffix(queued.DesiredSpec.Image, "@"+digest) || queued.DesiredOriginSource.CommitSHA != "next"), "rebuild or wrong release queued", queued)
			mustNoErr(t, svc.syncGitHubApps(ctx))
			ops, _ = state.ListOperations("", true)
			testkit.Require(t, len(ops) == 4, "duplicate actionable release")
			evidence, err := state.ListOperationEvidence(model.OperationEvidenceFilter{OperationID: saved.ID, PlatformAdmin: true, Types: []string{"build_storage_footprint"}})
			testkit.Require(t, !(err != nil || len(evidence) != 1), "missing graph footprint", len(evidence), err)
		})
	}
}

func TestBuildReuseFingerprintIncludesBuildSelection(t *testing.T) {
	source := model.AppSource{CommitSHA: "commit"}
	spec := model.AppSpec{Env: map[string]string{"SECRET": "private"}}
	policy := sourceimport.BuilderPodPolicy{}
	first := importBuildReuseFingerprint(source, spec, policy)
	for _, change := range []string{"suffix", "dependencies", "environment"} {
		next := model.CloneAppSource(&source)
		config := cloneImportSpec(spec)
		switch change {
		case "suffix":
			next.ImageNameSuffix = "worker"
		case "dependencies":
			next.ComposeDependsOn = []string{"database"}
		case "environment":
			config.Env["SECRET"] = "changed"
		}
		testkit.Require(t, importBuildReuseFingerprint(*next, config, policy) != first, "changed build selection reused", change)
	}
	testkit.Require(t, !strings.Contains(first, "private"), "secret escaped hash")
}

func TestBuildResultHashBindsConfigurationAndIgnoresProgress(t *testing.T) {
	spec := model.AppSpec{Image: "registry.example/service:build", Env: map[string]string{"MODE": "release"}}
	op := model.Operation{DesiredSpec: &spec, ConfigBaseSpec: &model.AppSpec{}, DesiredSource: &model.AppSource{Type: model.AppSourceTypeGitHubPublic, CommitSHA: "commit", ResolvedImageRef: spec.Image}}
	first := importBuildResultHash(op)
	op.Status = model.OperationStatusFailed
	op.ResultMessage = "billing blocked"
	op.UpdatedAt = time.Now()
	testkit.Require(t, importBuildResultHash(op) == first, "operation progress invalidated saved build")
	changed := cloneImportSpec(spec)
	changed.Env["MODE"] = "debug"
	op.DesiredSpec = &changed
	testkit.Require(t, importBuildResultHash(op) != first, "different saved configuration reused old digest")
}

func TestGitHubReleaseDecisionDeduplicatesPolling(t *testing.T) {
	state := newStoreTestDatabase(t, "")
	var output bytes.Buffer
	svc := &Service{Store: state, Logger: log.New(&output, "", 0)}
	app := model.App{ID: "app", TenantID: "tenant"}
	for i := 0; i < 3; i++ {
		svc.recordGitHubReleaseDecision(context.Background(), app, "commit", "fingerprint", "blocked_deploy_admission", githubsync.RetryState{}, 7)
	}
	testkit.Require(t, strings.Count(output.String(), "github release decision app=") == 1, "polling emitted duplicate evidence", output.String())
}
