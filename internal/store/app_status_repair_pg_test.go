package store

import (
	"context"
	"testing"
	"time"

	"fugue/internal/model"
)

func TestPostgresAppStatusRepairSkipsLockedRows(t *testing.T) {
	t.Parallel()
	s := newStoreTestDatabase(t, "")
	tenant, err := s.CreateTenant("Status repair")
	if err != nil {
		t.Fatal(err)
	}
	project, err := s.CreateProject(tenant.ID, "apps", "")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	makeStale := func(name string) model.App {
		t.Helper()
		app, err := s.CreateApp(tenant.ID, project.ID, name, "", model.AppSpec{
			Image: "registry.example/app:old", Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID,
		})
		if err != nil {
			t.Fatal(err)
		}
		_, err = s.db.ExecContext(ctx, `
UPDATE fugue_apps SET status_json = status_json || '{"phase":"failed","current_replicas":1}'::jsonb
WHERE id = $1`, app.ID)
		if err != nil {
			t.Fatal(err)
		}
		return app
	}
	locked, free := makeStale("busy"), makeStale("idle")
	assertStored := func(app model.App, phase string) {
		t.Helper()
		var storedPhase, storedImage string
		var updatedAt time.Time
		err := s.db.QueryRowContext(ctx, `
SELECT status_json->>'phase', spec_json->>'image', updated_at
FROM fugue_apps WHERE id = $1`, app.ID).Scan(&storedPhase, &storedImage, &updatedAt)
		if err != nil {
			t.Fatal(err)
		}
		if storedPhase != phase || storedImage != app.Spec.Image || !updatedAt.Equal(app.UpdatedAt.Truncate(time.Microsecond)) {
			t.Fatalf("%s stored phase=%s image=%s updatedAt=%s; want %s, %s, %s",
				app.Name, storedPhase, storedImage, updatedAt, phase, app.Spec.Image, app.UpdatedAt)
		}
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "SELECT id FROM fugue_apps WHERE id = $1 FOR UPDATE", locked.ID); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- s.pgRepairAppStatuses() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("app status repair waited for an unrelated active transaction")
	}
	assertStored(locked, "failed")
	assertStored(free, "unknown")
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := s.pgRepairAppStatuses(); err != nil {
		t.Fatal(err)
	}
	assertStored(locked, "unknown")
}
