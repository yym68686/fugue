package apprelease

import (
	"database/sql"
	"encoding/json"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testpostgres"
)

func TestRouteBusinessReleaseProjectionPostgresPreservesReadinessIdentity(t *testing.T) {
	db, err := sql.Open("pgx", testpostgres.Database(t, ""))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	tx, err := db.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(t.Context(), `CREATE TEMP TABLE fugue_app_releases(id text,tenant_id text DEFAULT '',app_id text DEFAULT '',role text DEFAULT '',source_ref text DEFAULT '',resolved_image_ref text DEFAULT '',upstream_url text DEFAULT '',runtime_id text DEFAULT '',deployment_name text DEFAULT '',service_name text DEFAULT '',status text DEFAULT '',status_reason text DEFAULT '',rollback_target_release_id text DEFAULT '',release_message text DEFAULT '',spec_snapshot_json jsonb,ready_at timestamptz,promoted_at timestamptz,retired_at timestamptz,retention_until timestamptz,created_at timestamptz DEFAULT now(),updated_at timestamptz DEFAULT now(),revision_workload_json jsonb)`)
	if err != nil {
		t.Fatal(err)
	}
	spec := model.AppSpec{Image: "registry.example/image:v1", RuntimeID: "runtime", Env: map[string]string{"UNUSED": strings.Repeat("x", 1<<20)}}
	raw, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	_, err = tx.ExecContext(t.Context(), `INSERT INTO fugue_app_releases(id,spec_snapshot_json,revision_workload_json) VALUES('full',$1,'{"deployment_uid":"proof"}'),('nil',NULL,NULL),('empty','{}',NULL)`, raw)
	if err != nil {
		t.Fatal(err)
	}
	releases, err := RouteReleases(t.Context(), tx)
	if err != nil {
		t.Fatal(err)
	}
	if len(releases) != 3 {
		t.Fatalf("projected %d releases, want 3", len(releases))
	}
	byID := make(map[string]model.AppRelease, len(releases))
	for _, release := range releases {
		byID[release.ID] = release
	}
	full := byID["full"]
	if byID["empty"].SpecSnapshot == nil || byID["nil"].SpecSnapshot != nil || full.SpecSnapshot == nil || full.SpecSnapshot.Image != spec.Image || full.SpecSnapshot.RuntimeID != spec.RuntimeID || len(full.SpecSnapshot.Env) != 0 || full.RevisionWorkload == nil || full.RevisionWorkload.DeploymentUID != "proof" {
		t.Fatalf("readiness identity changed: %+v", releases)
	}
	projected, err := json.Marshal(full)
	if err != nil {
		t.Fatal(err)
	}
	if len(projected) > 4096 {
		t.Fatalf("unneeded spec retained: %d bytes", len(projected))
	}
}
