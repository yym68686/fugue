package store

import (
	"context"
	"errors"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"testing"
	"time"
)

func retirementTestStore(t *testing.T) (*Store, model.DataWorkspace) {
	t.Helper()
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "retirement-fixture")
	w, err := s.CreateDataWorkspace(model.DataWorkspace{TenantID: tenant.ID, Name: "dataset"})
	mustNoErr(t, err)
	return s, w
}

func TestWorkspaceRetirementWaitsForObservedCacheCleanupAndReleaseClock(t *testing.T) {
	s, w := retirementTestStore(t)
	_, err := s.CreateDataSnapshot(model.DataSnapshot{WorkspaceID: w.ID, Version: "one"})
	mustNoErr(t, err)
	tr, err := s.CreateDataTransfer(model.DataTransfer{WorkspaceID: w.ID, Direction: "prewarm", Status: "completed", Cache: &model.DataPrewarmCache{State: "ready"}})
	mustNoErr(t, err)
	j, err := s.BeginDataWorkspaceRetirement(w, model.DataWorkspaceRetirementOptions{EvictCaches: true}, "api-key", "fixture")
	mustNoErr(t, err)
	if _, err = releaseWorkspaceRetirementForTest(t, s, j); !errors.Is(err, ErrConflict) {
		t.Fatalf("cache cleanup not awaited: %v", err)
	}
	testkit.Require(t, !(j.WorkspaceRetirement.Phase != "evicting" || j.WorkspaceRetirement.ReclaimAfter != nil), "failed release changed caller's durable phase")
	tr, err = s.GetDataTransfer(tr.ID)
	mustNoErr(t, err)
	tr.Cache.State = "removed"
	if _, err = s.UpdateDataTransfer(tr); err != nil {
		t.Fatalf("cleanup completion blocked by freeze: %v", err)
	}
	start := time.Now()
	j, err = releaseWorkspaceRetirementForTest(t, s, j)
	mustNoErr(t, err)
	testkit.Require(t, !(j.WorkspaceRetirement.ReclaimAfter == nil || j.WorkspaceRetirement.ReclaimAfter.Before(start.Add(DataRetirementGrace))), "grace did not start at reference release")
	if err = finalizeWorkspaceRetirementForTest(t, s, j); !errors.Is(err, ErrConflict) {
		t.Fatalf("early finalization: %v", err)
	}
	snaps, err := s.ListDataSnapshots(w.ID, false)
	testkit.Require(t, !(err != nil || len(snaps) != 0), snaps, err)
	stored, err := s.GetStorageMaintenanceJob(j.ID)
	testkit.Require(t, !(err != nil || stored.WorkspaceRetirement.ReleasedAt == nil), "release and clock not durable", stored, err)
}

func TestWorkspaceRetirementRunningTransfersRemainBlockers(t *testing.T) {
	s, w := retirementTestStore(t)
	_, err := s.CreateDataTransfer(model.DataTransfer{WorkspaceID: w.ID, Direction: "upload", Status: "running"})
	mustNoErr(t, err)
	_, err = s.BeginDataWorkspaceRetirement(w, model.DataWorkspaceRetirementOptions{CancelPlannedTransfers: true, RevokeGrants: true, EvictCaches: true}, "api-key", "fixture")
	testkit.Requiref(t, errors.Is(err, ErrConflict), "running upload canceled implicitly: %v", err)
}

func TestWorkspaceRetirementPreservesReferencesDuringGrace(t *testing.T) {
	s, w := retirementTestStore(t)
	m := model.DataManifest{Entries: []model.DataManifestEntry{{Kind: "file", SHA256: "abcd", Size: 1}}}
	_, err := s.CreateDataSnapshot(model.DataSnapshot{WorkspaceID: w.ID, Version: "one", Manifest: m})
	mustNoErr(t, err)
	j, err := s.BeginDataWorkspaceRetirement(w, model.DataWorkspaceRetirementOptions{}, "api-key", "fixture")
	mustNoErr(t, err)
	j, err = releaseWorkspaceRetirementForTest(t, s, j)
	mustNoErr(t, err)
	refs, err := s.ListDataGCReferences(context.Background())
	testkit.Require(t, !(err != nil || len(refs) == 0), "global GC lost retiring tombstone", refs, err)
}
