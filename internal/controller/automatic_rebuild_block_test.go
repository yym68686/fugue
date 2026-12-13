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
