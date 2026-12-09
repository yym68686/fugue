package store

import (
	"context"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestPostgresAppStatusRepairSkipsLockedRows(t *testing.T) {
	t.Parallel()
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Status repair")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	makeStale := func(name string) model.App {
		t.Helper()
		app, err := s.CreateApp(tenant.ID, project.ID, name, "", model.AppSpec{
			Image: "registry.example/app:old", Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID,
		})
		mustNoErr(t, err)
		_, err = s.db.ExecContext(ctx, `
UPDATE fugue_apps SET status_json = status_json || '{"phase":"failed","current_replicas":1}'::jsonb
WHERE id = $1`, app.ID)
		mustNoErr(t, err)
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
		mustNoErr(t, err)
		testkit.Requiref(t, !(storedPhase != phase || storedImage != app.Spec.Image || !updatedAt.Equal(app.UpdatedAt.Truncate(time.Microsecond))), "%s stored phase=%s image=%s updatedAt=%s; want %s, %s, %s", app.Name, storedPhase, storedImage, updatedAt, phase, app.Spec.Image, app.UpdatedAt)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	mustNoErr(t, err)
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "SELECT id FROM fugue_apps WHERE id = $1 FOR UPDATE", locked.ID); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- s.pgRepairAppStatuses() }()
	select {
	case err := <-done:
		mustNoErr(t, err)
	case <-ctx.Done():
		t.Fatal("app status repair waited for an unrelated active transaction")
	}
	assertStored(locked, "failed")
	assertStored(free, "unknown")
	mustNoErr(t, tx.Rollback())
	mustNoErr(t, s.pgRepairAppStatuses())
	assertStored(locked, "unknown")
}
