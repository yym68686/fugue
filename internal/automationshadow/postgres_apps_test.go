package automationshadow

import (
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"fugue/internal/store"
	"fugue/internal/store/contract"
	"fugue/internal/testpostgres"
)

//go:embed app_observation.sql
var appObservationSchema string

func TestPostgresShadowAppSummaryMatchesAPIAndInvalidatesOnWrite(t *testing.T) {
	ctx := t.Context()
	dsn := testpostgres.Database(t, "")
	state := store.New(dsn)
	t.Cleanup(func() { _ = state.Close() })
	if err := state.BootstrapSchema(); err != nil {
		t.Fatal(err)
	}
	admin, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	exec := func(query string) {
		t.Helper()
		if _, err := admin.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	exec(appObservationSchema)
	exec(`
		INSERT INTO public.fugue_tenants(id,name,slug,status,created_at,updated_at)
		VALUES ('tenant','Tenant','tenant','active',now(),now());
		INSERT INTO public.fugue_projects(id,tenant_id,name,slug,created_at,updated_at)
		VALUES ('project','tenant','First Project','first',now(),now()),
		       ('project2','tenant','Second Project','second',now(),now());
		INSERT INTO public.fugue_apps(id,tenant_id,project_id,name,spec_json,status_json,created_at,updated_at)
		VALUES ('app','tenant','project','App','{"image":"registry.test/app:v1","replicas":1,"env":{"PRIVATE":"fixture"},"files":[{"path":"/note","content":"private"}]}',
		        '{"phase":"ready","last_operation_id":"failed-job","last_failed_operation":{"id":"failed-job","updated_at":"2026-01-01T00:00:00Z"}}',now(),now());
		INSERT INTO public.fugue_automation_policies
			(id,tenant_id,project_id,name,kind,owner_type,scope_type,scope_id,mode,rules_json,generation,created_at,updated_at)
		VALUES ('policy','tenant','project','Policy','app_recovery','user','app','app','shadow','[{"id":"rule"}]',1,now(),now());
	`)
	roleName := fmt.Sprintf("fugue_shadow_apps_%d", os.Getpid())
	role := pgx.Identifier{roleName}.Sanitize()
	exec("CREATE ROLE " + role)
	defer exec("DROP OWNED BY " + role + "; DROP ROLE " + role)
	worker, err := sql.Open("pgx", dsn+"&role="+roleName)
	if err != nil {
		t.Fatal(err)
	}
	defer worker.Close()
	exec("GRANT USAGE ON SCHEMA fugue_automation_shadow TO " + role +
		"; GRANT EXECUTE ON FUNCTION fugue_automation_shadow.read_app_v1(text) TO " + role)
	for _, query := range []string{
		"SELECT spec_json FROM public.fugue_apps",
		"SELECT * FROM fugue_automation_shadow.app_observations_v1",
		"SELECT * FROM fugue_automation_shadow.app_observation_scan_v1",
		"DELETE FROM fugue_automation_shadow.app_observations_v1",
		"SELECT fugue_automation_shadow.invalidate_app_observation_v1()",
	} {
		if _, err := worker.ExecContext(ctx, query); err == nil {
			t.Fatalf("worker can bypass the read projection: %s", query)
		}
	}
	reader := PostgresApps{DB: worker}
	assertMissing := func() {
		t.Helper()
		if _, err := reader.ReadApp(ctx, "app"); !errors.Is(err, contract.ErrNotFound) {
			t.Fatalf("stale or unprojected app was readable: %v", err)
		}
	}
	refreshAndCompare := func() AppObservation {
		t.Helper()
		if err := state.ReconcileAutomationShadowApps(ctx); err != nil {
			t.Fatal(err)
		}
		app, err := state.GetApp("app")
		if err != nil {
			t.Fatal(err)
		}
		want, err := ObserveApp(app)
		if err != nil {
			t.Fatal(err)
		}
		got, err := reader.ReadApp(ctx, "app")
		if err != nil || got != want {
			t.Fatalf("worker summary %+v differs from API summary %+v: %v", got, want, err)
		}
		return got
	}

	assertMissing()
	first := refreshAndCompare()
	if !first.Eligible || first.Readiness != "unknown" || first.Revision == "" {
		t.Fatalf("fixture did not exercise canonical normalization: %+v", first)
	}
	exec(`UPDATE public.fugue_apps SET spec_json=jsonb_set(spec_json,'{image}','"registry.test/app:v2"') WHERE id='app'`)
	assertMissing()
	if second := refreshAndCompare(); second.Revision == first.Revision {
		t.Fatal("changed app spec retained the predecessor's revision")
	}
	exec(`UPDATE public.fugue_apps SET status_json='{"phase":"disabled"}' WHERE id='app'`)
	assertMissing()
	if disabled := refreshAndCompare(); disabled.Eligible || disabled.Revision != "" || !disabled.ReadinessObservedAt.IsZero() {
		t.Fatalf("disabled projection exposed evidence: %+v", disabled)
	}
	exec("UPDATE public.fugue_automation_policies SET mode='disabled' WHERE id='policy'")
	assertMissing()
	exec("UPDATE public.fugue_automation_policies SET mode='shadow' WHERE id='policy'")
	exec("UPDATE public.fugue_apps SET project_id='project2' WHERE id='app'")
	assertMissing()
	if err := state.ReconcileAutomationShadowApps(ctx); err != nil {
		t.Fatal(err)
	}
	assertMissing()
}

func TestPostgresShadowAppProjectionResumesPastBrokenOrLockedApps(t *testing.T) {
	ctx := t.Context()
	dsn := testpostgres.Database(t, "")
	state := store.New(dsn)
	t.Cleanup(func() { _ = state.Close() })
	if err := state.BootstrapSchema(); err != nil {
		t.Fatal(err)
	}
	if err := state.ReconcileAutomationShadowApps(ctx); err != nil {
		t.Fatalf("Controller without the worker schema: %v", err)
	}
	admin, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	if _, err := admin.ExecContext(ctx, appObservationSchema); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.ExecContext(ctx, `
		INSERT INTO public.fugue_tenants(id,name,slug,status,created_at,updated_at)
		VALUES ('tenant','Tenant','tenant','active',now(),now());
		INSERT INTO public.fugue_projects(id,tenant_id,name,slug,created_at,updated_at)
		VALUES ('project','tenant','Project','project',now(),now());
		INSERT INTO public.fugue_apps(id,tenant_id,project_id,name,spec_json,status_json,created_at,updated_at)
		SELECT 'app-' || lpad(i::text,2,'0'), 'tenant', 'project', 'App ' || i,
		       CASE WHEN i = 1 THEN '{"replicas":"invalid"}'::jsonb ELSE '{"replicas":1}'::jsonb END,
		       '{"phase":"ready"}',now(),now()
		FROM generate_series(1,17) AS i;
		INSERT INTO public.fugue_automation_policies
			(id,tenant_id,project_id,name,kind,owner_type,scope_type,scope_id,mode,rules_json,generation,created_at,updated_at)
		SELECT 'policy-' || id, tenant_id, project_id, 'Policy for ' || id,
		       'app_recovery','user','app',id,'shadow','[{"id":"rule"}]',1,now(),now()
		FROM public.fugue_apps;
	`); err != nil {
		t.Fatal(err)
	}
	peer := store.New(dsn)
	t.Cleanup(func() { _ = peer.Close() })
	if err := peer.BootstrapSchema(); err != nil {
		t.Fatal(err)
	}
	assertIDs := func(wantCount int, present, missing []string) {
		t.Helper()
		var count int
		if err := admin.QueryRowContext(ctx, "SELECT count(*) FROM fugue_automation_shadow.app_observations_v1").Scan(&count); err != nil || count != wantCount {
			t.Fatalf("summary count = %d, want %d: %v", count, wantCount, err)
		}
		reader := PostgresApps{DB: admin}
		for _, id := range present {
			if _, err := reader.ReadApp(ctx, id); err != nil {
				t.Fatalf("summary for %s: %v", id, err)
			}
		}
		for _, id := range missing {
			if _, err := reader.ReadApp(ctx, id); !errors.Is(err, contract.ErrNotFound) {
				t.Fatalf("summary for %s should be pending: %v", id, err)
			}
		}
	}

	lock, err := admin.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback()
	if _, err := lock.ExecContext(ctx, "SELECT 1 FROM fugue_automation_shadow.app_observation_scan_v1 FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	if err := peer.ReconcileAutomationShadowApps(ctx); err != nil {
		t.Fatal(err)
	}
	assertIDs(0, nil, nil)
	if err := lock.Rollback(); err != nil {
		t.Fatal(err)
	}

	appLock, err := admin.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer appLock.Rollback()
	if _, err := appLock.ExecContext(ctx, "UPDATE public.fugue_apps SET updated_at=now() WHERE id='app-02'"); err != nil {
		t.Fatal(err)
	}
	if err := state.ReconcileAutomationShadowApps(ctx); err == nil || !strings.Contains(err.Error(), "failed for 1 app(s)") {
		t.Fatalf("projection should report just the invalid record: %v", err)
	}
	assertIDs(14, []string{"app-16"}, []string{"app-01", "app-02", "app-17"})
	if err := appLock.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := peer.ReconcileAutomationShadowApps(ctx); err != nil {
		t.Fatalf("replacement did not start on the next page: %v", err)
	}
	assertIDs(15, []string{"app-17"}, []string{"app-01", "app-02"})
	if _, err := admin.ExecContext(ctx, `UPDATE public.fugue_apps SET spec_json='{"replicas":1}' WHERE id='app-01'`); err != nil {
		t.Fatal(err)
	}
	if err := peer.ReconcileAutomationShadowApps(ctx); err != nil {
		t.Fatal(err)
	}
	assertIDs(17, []string{"app-01", "app-02", "app-17"}, nil)
}
