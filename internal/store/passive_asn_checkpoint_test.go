package store

import (
	"errors"
	"path/filepath"
	"testing"
)

func TestGenericObservationWriterCannotModifyPassiveASN(t *testing.T) {
	for _, key := range []string{passiveASNCheckpointKey, passiveASNWriterKey} {
		ok, err := (&Store{}).UpdateObservationCheckpoint(t.Context(), key, func([]byte) ([]byte, error) {
			t.Fatal("generic writer entered the passive ASN namespace")
			return nil, nil
		})
		if ok || !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("checkpoint %s: accepted=%t err=%v", key, ok, err)
		}
	}
}

func TestPostgresPassiveASNCheckpointFencesDelayedAPIWriter(t *testing.T) {
	fixture := filepath.Join(t.TempDir(), "passive-asn")
	api, transfer := newStoreTestDatabase(t, fixture), newStoreTestDatabase(t, fixture)
	ctx := t.Context()
	legacy := []byte(`{"mapping":"legacy","comparisons":{}}`)
	const write = `INSERT INTO fugue_meta(key,value) VALUES($1,$2) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value`
	if _, err := api.db.ExecContext(ctx, write, observationCheckpointKey(passiveASNCheckpointKey), string(legacy)); err != nil {
		t.Fatal(err)
	}
	unexpected := func([]byte) ([]byte, error) {
		t.Fatal("inactive writer entered the checkpoint callback")
		return nil, nil
	}
	const ownerLock = `SELECT pg_try_advisory_xact_lock(hashtextextended($1,0))`
	var admitted bool
	started, err := api.WithAPIPassiveASNObservation(ctx, func() error {
		committed, err := api.UpdateAPIPassiveASNCheckpoint(ctx, func(raw []byte) ([]byte, error) {
			if string(raw) != string(legacy) {
				t.Fatalf("compatibility writer did not inherit prior checkpoint: %q", raw)
			}
			var couldTransfer bool
			if err := transfer.db.QueryRowContext(ctx, ownerLock, passiveASNWriterKey).Scan(&couldTransfer); err != nil || couldTransfer {
				t.Fatalf("transfer lock inside active checkpoint transaction: acquired=%t err=%v", couldTransfer, err)
			}
			return []byte(`{"mapping":"next","comparisons":{}}`), nil
		})
		if err != nil || !committed {
			t.Fatalf("compatible API write: committed=%t err=%v", committed, err)
		}

		// The running pass has collected evidence, but has not committed its
		// next write. Change the writer under the exclusive transaction lock.
		tx, err := transfer.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if err := tx.QueryRowContext(ctx, ownerLock, passiveASNWriterKey).Scan(&admitted); err != nil || !admitted {
			t.Fatalf("transfer lock after checkpoint commit: acquired=%t err=%v", admitted, err)
		}
		if _, err := tx.ExecContext(ctx, write, passiveASNWriterKey, "observation-worker"); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		if ok, err := api.UpdateAPIPassiveASNCheckpoint(ctx, unexpected); err != nil || ok {
			t.Fatalf("old in-flight API write: accepted=%t err=%v", ok, err)
		}
		return nil
	})
	if !started || !admitted || err != nil {
		t.Fatalf("compatible API pass: scheduled=%t transfer=%t err=%v", started, admitted, err)
	}
	if ok, err := api.WithAPIPassiveASNObservation(ctx, func() error {
		t.Fatal("former owner started another pass")
		return nil
	}); err != nil || ok {
		t.Fatalf("former owner schedule: accepted=%t err=%v", ok, err)
	}
	raw, err := api.ReadPassiveASNCheckpoint(ctx)
	if err != nil || string(raw) != `{"mapping":"next","comparisons":{}}` {
		t.Fatalf("reader lost compatible checkpoint after transfer: %q err=%v", raw, err)
	}
	if _, err := transfer.db.ExecContext(ctx, write, passiveASNWriterKey, "invalid"); err != nil {
		t.Fatal(err)
	}
	if ok, err := api.UpdateAPIPassiveASNCheckpoint(ctx, unexpected); err == nil || ok {
		t.Fatalf("invalid owner did not fail closed: accepted=%t err=%v", ok, err)
	}
}
