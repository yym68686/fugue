package store

import (
	"context"
	"testing"
	"time"

	"fugue/internal/model"
)

func TestPostgresStorageMaintenanceOwnerPreservesIntents(t *testing.T) {
	const fixture = "storage-maintenance-owner"
	api := newStoreTestDatabase(t, fixture)
	peer := newStoreTestDatabase(t, fixture)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	// Assert the literal legacy lock, independent of the new implementation.
	const legacyLock = "fugue-storage-maintenance-v1"
	runs := 0
	run := func() error { runs++; return nil }
	if held, err := peer.WithAdvisoryLock(ctx, legacyLock, func() error {
		return api.WithAPIStorageMaintenance(ctx, run)
	}); err != nil || !held || runs != 0 {
		t.Fatalf("legacy executor was not exclusive: held=%v runs=%d err=%v", held, runs, err)
	}
	if err := api.WithAPIStorageMaintenance(ctx, func() error {
		held, err := peer.WithAdvisoryLock(ctx, legacyLock, nil)
		if held || err != nil {
			t.Errorf("another executor or transfer entered the active pass: held=%v err=%v", held, err)
		}
		return run()
	}); err != nil || runs != 1 {
		t.Fatalf("missing owner did not preserve the API executor: runs=%d err=%v", runs, err)
	}
	setOwner := func(owner string) {
		t.Helper()
		held, err := peer.WithAdvisoryLock(ctx, legacyLock, func() error {
			_, err := peer.db.ExecContext(ctx, `INSERT INTO fugue_meta(key,value) VALUES($1,$2) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value`, storageMaintenanceOwnerKey, owner)
			return err
		})
		if !held || err != nil {
			t.Fatalf("could not update fixture owner: held=%v err=%v", held, err)
		}
	}
	setOwner("worker")
	if err := api.WithAPIStorageMaintenance(ctx, run); err != nil || runs != 1 {
		t.Fatalf("API ran after simulated transfer: runs=%d err=%v", runs, err)
	}
	created, err := api.CreateStorageMaintenanceJob(model.StorageMaintenanceJob{Kind: "backup-cleanup", Execute: true})
	if err != nil {
		t.Fatal(err)
	}
	if observed, err := peer.GetStorageMaintenanceJob(created.ID); err != nil || observed.Status != "queued" || observed.Attempts != 0 {
		t.Fatalf("foreground intent was not persisted intact: job=%+v err=%v", observed, err)
	}
	setOwner("unknown")
	if err := api.WithAPIStorageMaintenance(ctx, run); err == nil || runs != 1 {
		t.Fatalf("unknown owner did not fail closed: runs=%d err=%v", runs, err)
	}
}
