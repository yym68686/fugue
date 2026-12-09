package store

import (
	"context"
	"crypto/sha256"
	"errors"
	"fugue/internal/testkit"
	"path/filepath"
	"testing"
)

func TestGenericObservationWriterCannotModifyBackupInventory(t *testing.T) {
	key := backupInventoryKey(sha256.Sum256([]byte("backup namespace")))
	// Validate scope before touching a database or invoking a foreign callback.
	for _, k := range []string{key, backupInventoryOwnerKey} {
		ok, err := (&Store{}).UpdateObservationCheckpoint(t.Context(), k, func([]byte) ([]byte, error) {
			t.Fatal("generic writer entered the dedicated backup namespace")
			return nil, nil
		})
		testkit.Requiref(t, !(ok || !errors.Is(err, ErrInvalidInput)), "expected scope rejection, got %v, %v", ok, err)
	}
}

func TestPostgresBackupInventoryFencePreservesCursor(t *testing.T) {
	for _, profile := range []string{"legacy", "legacy-without-page-schema", "paged"} {
		t.Run(profile, func(t *testing.T) {
			fixture := filepath.Join(t.TempDir(), "inventory")
			s := newStoreTestDatabase(t, fixture)
			worker := newStoreTestDatabase(t, fixture)
			ctx := t.Context()
			updateStoragePolicy(t, s, func(settings *storagePolicySnapshot) {
				settings.Policy.CheckpointPages = profile == "paged"
			})
			updateStoragePolicy(t, worker, func(settings *storagePolicySnapshot) {
				settings.Policy.CheckpointPages = profile == "paged"
			})
			if profile == "legacy-without-page-schema" {
				if _, err := s.db.ExecContext(ctx, `ALTER TABLE fugue_observation_checkpoint_heads RENAME TO fixture_checkpoint_heads`); err != nil {
					t.Fatal(err)
				}
			}
			checkpoint := s.BackupInventoryCheckpointWriter()
			workerCheckpoint := worker.BackupInventoryWorkerCheckpoints()
			namespace := sha256.Sum256([]byte("backup namespace"))
			unexpectedPage := func(ObservationPages, []byte) (ObservationPages, error) {
				t.Fatal("inactive writer entered paged callback")
				return ObservationPages{}, nil
			}
			unexpectedLegacy := func([]byte) ([]byte, error) {
				t.Fatal("inactive writer entered legacy callback")
				return nil, nil
			}
			ok, err := workerCheckpoint.Update(ctx, namespace, unexpectedPage, unexpectedLegacy)
			testkit.Requiref(t, !(ok || err != nil), "standby writer accepted=%t err=%v", ok, err)
			verifyTransferBlocked := func() {
				if changed, err := worker.TransferBackupInventoryToWorker(ctx); err != nil || changed {
					t.Fatalf("owner changed during page: changed=%t err=%v", changed, err)
				}
			}
			ok, err = checkpoint.Update(ctx, namespace, func(ObservationPages, []byte) (ObservationPages, error) {
				verifyTransferBlocked()
				return ObservationPages{Metadata: []byte("next")}, nil
			}, func([]byte) ([]byte, error) {
				verifyTransferBlocked()
				return []byte("next"), nil
			})
			testkit.Requiref(t, !(!ok || err != nil), "initial API page: accepted=%t err=%v", ok, err)
			for i := 0; i < 2; i++ {
				if changed, err := worker.TransferBackupInventoryToWorker(ctx); err != nil || !changed {
					t.Fatalf("owner transfer %d: changed=%t err=%v", i, changed, err)
				}
			}
			if owned, err := workerCheckpoint.OwnsExecution(ctx); err != nil || !owned {
				t.Fatalf("worker owner: owned=%t err=%v", owned, err)
			}
			ok, err = checkpoint.Update(ctx, namespace, unexpectedPage, unexpectedLegacy)
			testkit.Requiref(t, !(ok || err != nil), "former writer accepted=%t err=%v", ok, err)
			checkCursor := func(raw []byte) []byte {
				testkit.Requiref(t, string(raw) == "next", "worker did not inherit the API cursor: %q", raw)
				return []byte("worker next")
			}
			ok, err = workerCheckpoint.Update(ctx, namespace, func(pages ObservationPages, _ []byte) (ObservationPages, error) {
				return ObservationPages{Metadata: checkCursor(pages.Metadata)}, nil
			}, func(raw []byte) ([]byte, error) { return checkCursor(raw), nil })
			testkit.Requiref(t, !(!ok || err != nil), "worker page: accepted=%t err=%v", ok, err)
			pages, legacy, err := checkpoint.Read(ctx, namespace)
			if profile == "paged" {
				legacy = pages.Metadata
			}
			testkit.Requiref(t, !(err != nil || string(legacy) != "worker next"), "cursor after owner change: %q, err=%v", legacy, err)
		})
	}
}

func TestObservationCheckpointRestartLockAndCanceledWrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "postgres-fixture")
	a, b := newStoreTestDatabase(t, path), newStoreTestDatabase(t, path)
	ok, err := a.UpdateObservationCheckpoint(t.Context(), "scan", func(raw []byte) ([]byte, error) {
		testkit.Require(t, len(raw) == 0, "unexpected initial value")
		acquired, e := b.UpdateObservationCheckpoint(t.Context(), "scan", func([]byte) ([]byte, error) { t.Fatal("concurrent callback ran"); return nil, nil })
		testkit.Requiref(t, !(e != nil || acquired), "lock: %v %v", acquired, e)
		return []byte(`{"page":1}`), nil
	})
	testkit.Require(t, !(!ok || err != nil), ok, err)
	raw, err := b.ReadObservationCheckpoint(t.Context(), "scan")
	testkit.Require(t, !(err != nil || string(raw) != `{"page":1}`), string(raw), err)
	ctx, cancel := context.WithCancel(t.Context())
	_, err = b.UpdateObservationCheckpoint(ctx, "scan", func([]byte) ([]byte, error) { cancel(); return []byte(`{"page":2}`), nil })
	testkit.Require(t, errors.Is(err, context.Canceled), err)
	raw, _ = a.ReadObservationCheckpoint(t.Context(), "scan")
	testkit.Require(t, string(raw) == `{"page":1}`, "canceled update changed cursor")
}
