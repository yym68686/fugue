package automationshadow

import (
	"database/sql"
	_ "embed"
	"fmt"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"

	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/testpostgres"
)

//go:embed policies.sql
var policySchema string

func TestPostgresShadowPoliciesAreReadOnlyAndProjected(t *testing.T) {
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
	exec(`INSERT INTO public.fugue_tenants(id,name,slug,status,created_at,updated_at)
VALUES ('tenant','Tenant','tenant','active',now(),now())`)
	exec(policySchema)
	exec(`INSERT INTO public.fugue_automation_policies
(id, tenant_id, project_id, kind, owner_type, scope_type, scope_id, mode, managed,
 generation, rules_json, priority, name, metadata_json, description, source_ref, created_at, updated_at)
VALUES
('shadow-z', 'tenant', NULL, 'app_recovery', 'user', 'app', 'app', 'shadow', false, 3, '[{"id":"rule-z"}]', 1, 'Z', '{}', '', '', now(), now()),
('disabled', 'tenant', NULL, 'app_recovery', 'user', 'app', 'app', 'disabled', false, 2, '[{"id":"disabled-rule"}]', 2, 'A', '{"unneeded":"secret"}', '', '', now(), now()),
('shadow-a', 'tenant', NULL, 'app_recovery', 'user', 'app', 'app', 'shadow', false, 4, '[{"id":"rule-a"}]', 1, 'B', '{}', '', '', now(), now())`)
	name := fmt.Sprintf("fugue_shadow_policies_%d", os.Getpid())
	role := pgx.Identifier{name}.Sanitize()
	exec("CREATE ROLE " + role)
	defer exec("DROP OWNED BY " + role + "; DROP ROLE " + role)
	db, err := sql.Open("pgx", dsn+"&role="+name)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	projection := PostgresPolicies{DB: db}
	if _, err := projection.ListAutomationShadowPolicies(ctx); err == nil {
		t.Fatal("unprovisioned role can list policies")
	}
	exec("GRANT USAGE ON SCHEMA fugue_automation_shadow TO " + role +
		"; GRANT EXECUTE ON FUNCTION fugue_automation_shadow.list_policies_v1() TO " + role)
	for _, query := range []string{
		"SELECT metadata_json FROM public.fugue_automation_policies",
		"UPDATE public.fugue_automation_policies SET mode='disabled'",
		"SELECT metadata_json FROM fugue_automation_shadow.list_policies_v1()",
	} {
		if _, err := db.ExecContext(ctx, query); err == nil {
			t.Fatalf("projection role could execute %s", query)
		}
	}
	rows, err := projection.ListAutomationShadowPolicies(ctx)
	if err != nil || len(rows) != 3 {
		t.Fatalf("cannot read ordered projection: rows=%d err=%v", len(rows), err)
	}
	if rows[0].ID != "disabled" || rows[0].Mode != model.GatePolicyModeDisabled || len(rows[0].Rules) != 0 ||
		rows[1].ID != "shadow-a" || rows[1].Generation != 4 || len(rows[1].Rules) != 1 || rows[1].Rules[0].ID != "rule-a" ||
		rows[2].ID != "shadow-z" {
		t.Fatalf("policy order, evaluation input or redaction changed: %+v", rows)
	}
}
