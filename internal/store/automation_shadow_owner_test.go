package store

import (
	"errors"
	"testing"
	"time"

	"fugue/internal/model"
)

func TestAutomationShadowWriteFencesAfterTransfer(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := newStoreTestDatabase(t, "")
	_, _, app, policy := createAutomationIntentParents(t, db, "Shadow Owner")
	now := time.Now().UTC().Truncate(time.Microsecond)
	intent := testObservedAutomationIntentFrom(t, policy, app, now, model.AutomationIntentSourceControlLoop)
	intent, _, err := db.CreateAutomationActionIntent(intent)
	if err != nil {
		t.Fatal(err)
	}
	writeCursor := func([]byte) ([]byte, error) { return []byte("{}"), nil }
	if updated, err := db.UpdateObservationCheckpoint(ctx, AutomationShadowCursorKey, writeCursor); err != nil || !updated {
		t.Fatalf("default API owner cannot advance cursor: updated=%t err=%v", updated, err)
	}
	if _, err := db.UpdateObservationCheckpoint(ctx, AutomationShadowOwnerKey, writeCursor); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("generic checkpoint can change owner: %v", err)
	}

	tx, err := db.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, AutomationShadowOwnerKey); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO fugue_meta(key,value) VALUES($1,'worker')`, AutomationShadowOwnerKey); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	if owns, err := db.APIOwnsAutomationShadow(ctx); err != nil || owns {
		t.Fatalf("API still owns evaluation: owns=%t err=%v", owns, err)
	}
	if _, _, err := db.CreateAutomationActionIntent(intent); !errors.Is(err, ErrConflict) {
		t.Fatalf("old evaluator can write an intent: %v", err)
	}
	if _, _, err := db.CreateAutomationActionDispatch(testAutomationActionDispatch(intent, now)); !errors.Is(err, ErrConflict) {
		t.Fatalf("old evaluator can prepare a dispatch: %v", err)
	}
	if updated, err := db.UpdateObservationCheckpoint(ctx, AutomationShadowCursorKey, writeCursor); err != nil || updated {
		t.Fatalf("old evaluator can advance cursor: updated=%t err=%v", updated, err)
	}
	if err := db.AppendAuditEvent(model.AuditEvent{ActorType: model.ActorTypeSystem, ActorID: AutomationShadowActorID}); !errors.Is(err, ErrConflict) {
		t.Fatalf("old evaluator can append a loop audit event: %v", err)
	}
	replay := testObservedAutomationIntent(t, policy, app, now)
	if _, created, err := db.CreateAutomationActionIntent(replay); err != nil || !created {
		t.Fatalf("HTTP admin replay was fenced with the scheduler: created=%t err=%v", created, err)
	}
}
