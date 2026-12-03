package store

import (
	"context"
	"testing"
	"time"
)

func TestPlatformOfflineRecoverySessionLossPreservesCheckpoint(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	const key = "edge-offline-recovery/test-checkpoint"
	update := func(label string) func([]byte) ([]byte, error) {
		return func([]byte) ([]byte, error) { return []byte(label), nil }
	}
	held, err := s.WithPlatformOfflineRecovery(ctx, func(old context.Context, check func() error) error {
		if ok, err := s.UpdateObservationCheckpoint(old, key, update("claimed")); !ok || err != nil {
			t.Fatalf("cannot persist claim: updated=%t err=%v", ok, err)
		}
		if held, err := s.WithAdvisoryLock(ctx, producerOfflineRecoveryLock, nil); held || err != nil {
			t.Fatalf("legacy recovery election can overlap: held=%t err=%v", held, err)
		}
		session := old.Value(producerPublicationSessionKey{}).(producerPublicationSession)
		var pid int
		if err := session.conn.QueryRowContext(old, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
			t.Fatal(err)
		}
		var ended bool
		if err := s.db.QueryRowContext(ctx, `SELECT pg_terminate_backend($1,5000)`, pid).Scan(&ended); err != nil || !ended {
			t.Fatalf("terminate recovery session: terminated=%t err=%v", ended, err)
		}
		if ok, err := s.UpdateObservationCheckpoint(context.WithoutCancel(old), key, update("stale")); ok || err == nil {
			t.Fatalf("stale recovery wrote completion: updated=%t err=%v", ok, err)
		}
		if err := check(); err == nil {
			t.Fatal("recovery would continue using a dead session")
		}
		ok, err := s.WithPlatformOfflineRecovery(ctx, func(next context.Context, _ func() error) error {
			written, err := s.UpdateObservationCheckpoint(next, key, func(raw []byte) ([]byte, error) {
				if string(raw) != "claimed" {
					t.Fatalf("restart lost persisted claim: %q", raw)
				}
				return []byte("completed"), nil
			})
			if !written {
				t.Fatal("replacement did not advance the checkpoint")
			}
			return err
		})
		if !ok {
			t.Fatal("replacement cannot acquire recovery election")
		}
		return err
	})
	if !held || err != nil {
		t.Fatalf("recovery failed: held=%t err=%v", held, err)
	}
	var expired context.Context
	held, err = s.WithPlatformOfflineRecovery(ctx, func(next context.Context, _ func() error) error {
		expired = context.WithoutCancel(next)
		return nil
	})
	if !held || err != nil {
		t.Fatalf("cannot exercise clean lease exit: held=%t err=%v", held, err)
	}
	if ok, err := s.UpdateObservationCheckpoint(expired, key, update("after-release")); ok || err == nil {
		t.Fatalf("returning callback did not revoke its context: updated=%t err=%v", ok, err)
	}
	// Independent reports are outside the recovery scheduler's session.
	if ok, err := s.UpdateObservationCheckpoint(ctx, key, update("reported")); !ok || err != nil {
		t.Fatalf("independent report was fenced: updated=%t err=%v", ok, err)
	}
}
