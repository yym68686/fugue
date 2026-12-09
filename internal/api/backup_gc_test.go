package api

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestBackupArtifactCleanupCandidatesHonorRestoreInterlocksAndMarker(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Backup Cleanup")
	project := mustCreateProject(t, stateStore, tenant.ID, "backup-cleanup", "")
	app, err := stateStore.CreateApp(tenant.ID, project.ID, "backup-cleanup", "", model.AppSpec{
		Image: "registry.invalid/example:latest", RuntimeID: model.DefaultManagedRuntimeID, Replicas: 1,
	})
	mustNoErr(t, err)
	newArtifact := func(id string) model.BackupArtifact {
		t.Helper()
		target := model.BackupTarget{Type: model.BackupTargetAppDatabase, TenantID: tenant.ID, ProjectID: project.ID, AppID: app.ID}
		run, err := stateStore.CreateBackupRun(model.BackupRun{TenantID: tenant.ID, ProjectID: project.ID, AppID: app.ID, Target: target})
		mustNoErr(t, err)
		objectDir := "apps/" + tenant.ID + "/" + project.ID + "/" + app.ID + "/" + run.ID
		artifact, err := stateStore.CreateBackupArtifact(model.BackupArtifact{
			ID:                id,
			RunID:             run.ID,
			TenantID:          tenant.ID,
			Target:            target,
			Kind:              model.BackupArtifactKindAppPGDump,
			ObjectKey:         objectDir + "/database.dump",
			ManifestObjectKey: objectDir + "/manifest.json",
			Status:            model.BackupArtifactStatusActive,
		})
		mustNoErr(t, err)
		return artifact
	}

	protectedByPlan := newArtifact("with-plan")
	if _, err := stateStore.CreateBackupRestorePlan(model.BackupRestorePlan{
		ID:         "plan-with-artifact",
		ArtifactID: protectedByPlan.ID,
		TenantID:   protectedByPlan.TenantID,
		Target:     protectedByPlan.Target,
		Mode:       model.BackupRestoreModePlanOnly,
		Status:     model.BackupRestoreStatusPlanned,
	}); err != nil {
		t.Fatalf("create restore plan: %v", err)
	}
	if _, err := stateStore.MarkBackupArtifactDeleted(protectedByPlan.ID, protectedByPlan.TenantID, false); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("delete artifact with restore plan error = %v, want conflict", err)
	}
	stillActive, err := stateStore.GetBackupArtifact(protectedByPlan.ID, protectedByPlan.TenantID, false)
	mustNoErr(t, err)
	testkit.Requiref(t, !(stillActive.Status != model.BackupArtifactStatusActive || stillActive.DeletedAt != nil), "restore-protected artifact changed: %+v", stillActive)

	collectable := newArtifact("collectable")
	if _, err := stateStore.MarkBackupArtifactDeleted(collectable.ID, collectable.TenantID, false); err != nil {
		t.Fatalf("delete collectable artifact: %v", err)
	}

	candidates, err := stateStore.ListBackupArtifactCleanupCandidates(store.BackupArtifactCleanupFilter{
		Before: time.Now().UTC().Add(time.Minute),
		Limit:  10,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(candidates) != 1 || candidates[0].ID != collectable.ID), "unexpected candidates: %#v", candidates)
	mustNoErr(t, stateStore.MarkBackupArtifactPhysicalDeleted(collectable.ID, time.Now().UTC()))
	candidates, err = stateStore.ListBackupArtifactCleanupCandidates(store.BackupArtifactCleanupFilter{
		Before: time.Now().UTC().Add(time.Minute),
		Limit:  10,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, len(candidates) == 0, "marked artifact remained a candidate: %#v", candidates)
	if err := stateStore.MarkBackupArtifactPhysicalDeleted("missing", time.Now().UTC()); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("missing marker error = %v, want not found", err)
	}

	alreadyDeleted := newArtifact("deleted-cannot-plan")
	if _, err := stateStore.MarkBackupArtifactDeleted(alreadyDeleted.ID, alreadyDeleted.TenantID, false); err != nil {
		t.Fatalf("delete artifact before restore plan: %v", err)
	}
	if _, err := stateStore.CreateBackupRestorePlan(model.BackupRestorePlan{
		ID:         "plan-after-delete",
		ArtifactID: alreadyDeleted.ID,
		TenantID:   alreadyDeleted.TenantID,
		Target:     alreadyDeleted.Target,
		Mode:       model.BackupRestoreModePlanOnly,
		Status:     model.BackupRestoreStatusPlanned,
	}); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("restore plan for deleted artifact error = %v, want conflict", err)
	}
}

func TestSweepDeletedBackupArtifactsDeletesObjectsAndPersistsMarker(t *testing.T) {
	t.Parallel()

	var deleteBody string
	s3Server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || !hasQueryKey(r, "delete") {
			http.Error(w, "unexpected request", http.StatusBadRequest)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		deleteBody = string(body)
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(`<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"></DeleteResult>`))
	}))
	defer s3Server.Close()

	stateStore := newStoreTestDatabase(t, "")
	backend, err := stateStore.CreateBackupBackend(model.BackupBackend{
		Name:     "gc-test",
		Provider: model.DataBackendProviderS3,
		Bucket:   "bucket",
		Endpoint: s3Server.URL,
		Region:   "us-east-1",
		Prefix:   "backup-root",
		Status:   "active",
		Credentials: model.DataBackendCredentials{
			AccessKeyID:     "access",
			SecretAccessKey: "secret",
		},
		Capabilities: model.DataBackendCapabilitiesForProvider(model.DataBackendProviderS3),
	})
	mustNoErr(t, err)
	target := model.BackupTarget{Type: model.BackupTargetControlPlaneDatabase}
	run, err := stateStore.CreateBackupRun(model.BackupRun{Target: target, BackendID: backend.ID})
	mustNoErr(t, err)
	objectDir := "control-plane/2026/07/29/" + run.ID
	deletedAt := time.Now().UTC().Add(-2 * backupArtifactGCGrace)
	artifact, err := stateStore.CreateBackupArtifact(model.BackupArtifact{
		ID:                "artifact-gc",
		RunID:             run.ID,
		Target:            target,
		BackendID:         backend.ID,
		Kind:              model.BackupArtifactKindControlPlanePGDump,
		ObjectKey:         objectDir + "/control-plane.dump",
		ManifestObjectKey: objectDir + "/manifest.json",
		Status:            model.BackupArtifactStatusDeleted,
		DeletedAt:         &deletedAt,
	})
	mustNoErr(t, err)

	server := &Server{store: stateStore}
	server.sweepDeletedBackupArtifacts(t.Context())
	for _, key := range []string{
		"backup-root/" + artifact.ObjectKey,
		"backup-root/" + artifact.ManifestObjectKey,
	} {
		testkit.Requiref(t, strings.Contains(deleteBody, "<Key>"+key+"</Key>"), "delete request missing %s: %s", key, deleteBody)
	}
	candidates, err := stateStore.ListBackupArtifactCleanupCandidates(store.BackupArtifactCleanupFilter{
		Before: time.Now().UTC(),
		Limit:  10,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, len(candidates) == 0, "sweep did not persist the physical deletion marker: %#v", candidates)
}
