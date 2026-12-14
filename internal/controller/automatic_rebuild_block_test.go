package controller

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"fugue/internal/buildadmission"
	"fugue/internal/model"
	"fugue/internal/sourceimport"
)

func TestAutomaticRebuildRespectsImmutableInputFailure(t *testing.T) {
	ctx := context.Background()
	db := newStoreTestDatabase(t, "")
	tenant, err := db.CreateTenant("synthetic")
	mustNoErr(t, err)
	project, err := db.CreateProject(tenant.ID, "apps", "")
	mustNoErr(t, err)
	app, err := db.CreateApp(tenant.ID, project.ID, "worker", "", model.AppSpec{Replicas: 1, Image: "example.invalid/sample:v1"})
	mustNoErr(t, err)
	s := &Service{Store: db}
	source := model.AppSource{Type: model.AppSourceTypeUpload, ArchiveSHA256: strings.Repeat("a", 64)}
	resolved := source
	resolved.CommitSHA = resolved.ArchiveSHA256
	policy := s.effectiveImportBuilderPolicy(s.importBuilderMemoryCeilingBytes(app.TenantID))
	fingerprint := buildadmission.InputFingerprint(resolved, app.Spec, policy)
	mustNoErr(t, s.buildAdmission().RecordPermanentFailure(ctx, app, "previous", fingerprint, &sourceimport.BuilderResourceFailure{Resource: "memory", LimitBytes: 16 << 20}))
	s.now = func() time.Time { return time.Now().Add(48 * time.Hour) }
	_, _, err = s.imageRebuildRetryAt(ctx, app, source)
	var cause *sourceimport.BuilderResourceFailure
	if !errors.As(err, &cause) || !cause.Preflight {
		t.Fatalf("expected durable input rejection, got %v", err)
	}
	source.ArchiveSHA256 = strings.Repeat("b", 64)
	if _, deferred, err := s.imageRebuildRetryAt(ctx, app, source); err != nil || deferred {
		t.Fatalf("new archive blocked: %v", err)
	}
	source = model.AppSource{Type: model.AppSourceTypeGitHubPublic, CommitSHA: resolved.CommitSHA}
	if _, deferred, err := s.imageRebuildRetryAt(ctx, app, source); err != nil || deferred {
		t.Fatalf("mutable source blocked: %v", err)
	}
}

func TestRebuildHonorsGitHubSyncAuthority(t *testing.T) {
	s := &Service{}
	s.Config.GitHubSyncInterval = time.Minute
	origin := model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/service", RepoBranch: "main", CommitSHA: strings.Repeat("1", 40)}
	sync := &model.AppSourceSyncStatus{Provider: model.AppSourceSyncProviderGitHub, Phase: model.AppSourceSyncPhaseOK, LastCheckedCommitSHA: strings.Repeat("2", 40)}
	app := model.App{Spec: model.AppSpec{Replicas: 1}, OriginSource: &origin}
	app.Status.SourceSync = sync
	source := origin
	source.RepoURL = "example/service.git"
	source.RepoBranch = "refs/heads/main"
	check := func(reason string, wantBlocked bool) {
		t.Helper()
		if err := s.checkRebuildSourceSync(app, source); (err != nil) != wantBlocked {
			t.Fatalf("%s: want blocked=%v, got %v", reason, wantBlocked, err)
		}
	}
	check("changed branch belongs to sync", true)
	s.Config.GitHubSyncInterval = 0
	check("inactive sync cannot take ownership", false)
	s.Config.GitHubSyncInterval = time.Minute
	app.Spec.ComposeRuntime = &model.AppComposeRuntime{}
	check("pinned compose build", false)
	app.Spec.ComposeRuntime = nil
	source.CommitSHA = strings.Repeat("3", 40)
	check("independent build commit", false)
	source = origin
	sync.Phase = model.AppSourceSyncPhaseSuspended
	check("suspended credentials", true)
	source.RepoAuthToken = "different"
	check("independent credentials", false)
	source = origin
	source.RepoBranch = "release"
	check("independent branch", false)
	source = origin
	source.RepoURL = "example/other"
	check("independent repository", false)
	source = origin
	sync.Phase = model.AppSourceSyncPhaseOK
	sync.LastCheckedCommitSHA = origin.CommitSHA
	check("recovered credentials and unchanged head", false)
}

func TestMissingImageCannotBypassGitHubSync(t *testing.T) {
	db := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, db, "rebuild sync")
	project := mustCreateProject(t, db, tenant.ID, "apps", "")
	source := model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/service", RepoBranch: "main", CommitSHA: strings.Repeat("1", 40), BuildStrategy: model.AppBuildStrategyDockerfile}
	app, err := db.CreateImportedApp(tenant.ID, project.ID, "worker", "", model.AppSpec{Image: "registry.example.invalid/service:old", Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID}, source, model.AppRoute{})
	mustNoErr(t, err)
	s := &Service{Store: db}
	s.Config.GitHubSyncInterval = time.Minute
	observe := func(phase, commit string, expectedOps int) {
		t.Helper()
		now := time.Now().UTC()
		updated, err := db.RecordAppSourceSyncCheck(context.Background(), app, &model.AppSourceSyncStatus{Provider: model.AppSourceSyncProviderGitHub, Phase: phase, LastCheckedCommitSHA: commit, LastCheckedAt: &now})
		mustNoErr(t, err)
		if !updated {
			t.Fatal("source observation lost")
		}
		app, err = db.GetAppMetadata(app.ID)
		mustNoErr(t, err)
		for i := 0; i < 2; i++ {
			if err := s.handleMissingDeployImage(context.Background(), model.Operation{}, app, deployImageTarget{RuntimeID: app.Spec.RuntimeID}, app.Spec.Image, "managed image"); err == nil {
				t.Fatal("missing image must block deployment")
			}
		}
		ops, err := db.ListOperationsByApp(app.TenantID, false, app.ID)
		mustNoErr(t, err)
		if len(ops) != expectedOps {
			t.Fatalf("phase=%s commit=%s: created %d operations, want %d", phase, commit, len(ops), expectedOps)
		}
	}
	observe(model.AppSourceSyncPhaseSuspended, "", 0)
	observe(model.AppSourceSyncPhaseOK, strings.Repeat("2", 40), 0)
	observe(model.AppSourceSyncPhaseOK, source.CommitSHA, 1)
}
