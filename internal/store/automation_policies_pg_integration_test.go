package store

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"

	"fugue/internal/testkit"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestAutomationPolicyPostgresIntegration(t *testing.T) {
	databaseURL := strings.TrimSpace(os.Getenv("FUGUE_TEST_DATABASE_URL"))
	if databaseURL == "" {
		t.Skip("set FUGUE_TEST_DATABASE_URL to run automation policy Postgres integration test")
	}

	stateStore := New(databaseURL)
	mustNoErr(t, stateStore.Init())
	t.Cleanup(func() {
		_ = stateStore.db.Close()
	})
	suffix := model.NewID("integration")
	tenant := mustCreateTenant(t, stateStore, "automation-pg-integration-"+suffix)
	t.Cleanup(func() {
		_, _ = stateStore.DeleteTenant(tenant.ID)
	})
	project := mustCreateProject(t, stateStore, tenant.ID, "automation-pg-project-"+suffix, "")

	policy := testAutomationPolicy(tenant.ID, project.ID, "Postgres Recovery")
	created, err := stateStore.CreateAutomationPolicy(policy)
	mustNoErr(t, err)
	testkit.Requiref(t, created.Generation == 1, "created generation=%d, want 1", created.Generation)
	listed, err := stateStore.ListAutomationPolicies(AutomationPolicyFilter{TenantID: tenant.ID})
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(listed) != 1 || listed[0].ID != created.ID), "listed policies=%+v", listed)

	created.Name = "Postgres Recovery Shadow"
	created.Mode = model.GatePolicyModeShadow
	updated, err := stateStore.UpdateAutomationPolicy(created, tenant.ID, false, 1)
	mustNoErr(t, err)
	testkit.Requiref(t, updated.Generation == 2, "updated generation=%d, want 2", updated.Generation)
	if _, err := stateStore.UpdateAutomationPolicy(updated, tenant.ID, false, 1); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale update error=%v, want conflict", err)
	}
	if _, err := stateStore.DeleteAutomationPolicy(updated.ID, tenant.ID, false, 2); err != nil {
		t.Fatal(err)
	}
	if _, err := stateStore.GetAutomationPolicy(updated.ID, tenant.ID, false); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted policy get error=%v, want not found", err)
	}

	targetProject := mustCreateProject(t, stateStore, tenant.ID, "automation-pg-target-"+suffix, "")
	app, err := stateStore.CreateApp(tenant.ID, project.ID, "automation-pg-app-"+suffix, "", model.AppSpec{
		Image:     "ghcr.io/example/automation-pg:latest",
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	})
	mustNoErr(t, err)
	appPolicy := testAutomationPolicy(tenant.ID, project.ID, "Postgres App Move")
	appPolicy.Scope = model.AutomationScope{Type: model.AutomationScopeApp, ID: app.ID}
	appPolicy, err = stateStore.CreateAutomationPolicy(appPolicy)
	mustNoErr(t, err)
	_, err = stateStore.MoveAppProject(app.ID, AppProjectMoveOptions{TargetProjectID: targetProject.ID})
	mustNoErr(t, err)
	movedPolicy, err := stateStore.GetAutomationPolicy(appPolicy.ID, tenant.ID, false)
	mustNoErr(t, err)
	testkit.Requiref(t, !(movedPolicy.ProjectID != targetProject.ID || movedPolicy.Generation != 2), "Postgres policy did not follow app move: %+v", movedPolicy)

	pendingApp, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "automation-pg-pending-"+suffix, "", model.AppSpec{
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, model.AppSource{
		Type:          model.AppSourceTypeGitHubPublic,
		RepoURL:       "https://github.com/example/automation-pg-pending",
		BuildStrategy: model.AppBuildStrategyBuildpacks,
	}, model.AppRoute{})
	mustNoErr(t, err)
	purgePolicy := testAutomationPolicy(tenant.ID, project.ID, "Postgres App Purge")
	purgePolicy.Scope = model.AutomationScope{Type: model.AutomationScopeApp, ID: pendingApp.ID}
	purgePolicy, err = stateStore.CreateAutomationPolicy(purgePolicy)
	mustNoErr(t, err)
	if _, err := stateStore.PurgeApp(pendingApp.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := stateStore.GetAutomationPolicy(purgePolicy.ID, tenant.ID, false); !errors.Is(err, ErrNotFound) {
		t.Fatalf("purged Postgres app policy error=%v, want not found", err)
	}

	// The test is intentionally independent of the JSON path and confirms the
	// parent composite foreign key rejects a project from another tenant.
	otherTenant := mustCreateTenant(t, stateStore, "automation-pg-other-"+suffix)
	t.Cleanup(func() {
		_, _ = stateStore.DeleteTenant(otherTenant.ID)
	})
	otherProject := mustCreateProject(t, stateStore, otherTenant.ID, "automation-pg-other-project-"+suffix, "")
	mismatched := testAutomationPolicy(tenant.ID, otherProject.ID, "Mismatched")
	mismatched.ID = "automation_policy_mismatched_parent"
	mismatched.Generation = 1
	mismatched.CreatedAt = time.Now().UTC()
	mismatched.UpdatedAt = mismatched.CreatedAt
	rulesJSON, metadataJSON, err := marshalAutomationPolicyJSON(mismatched)
	mustNoErr(t, err)
	_, err = stateStore.db.ExecContext(context.Background(), `
INSERT INTO fugue_automation_policies (
	id, tenant_id, project_id, name, description, kind, owner_type,
	scope_type, scope_id, mode, priority, managed, source_ref,
	rules_json, generation, metadata_json, created_at, updated_at
)
VALUES (
	$1, $2, $3, $4, $5, $6, $7,
	$8, $9, $10, $11, $12, $13,
	$14::jsonb, $15, $16::jsonb, $17, $18
)`,
		mismatched.ID, mismatched.TenantID, mismatched.ProjectID, mismatched.Name, mismatched.Description, mismatched.Kind, mismatched.OwnerType,
		mismatched.Scope.Type, mismatched.Scope.ID, mismatched.Mode, mismatched.Priority, mismatched.Managed, mismatched.SourceRef,
		rulesJSON, mismatched.Generation, metadataJSON, mismatched.CreatedAt, mismatched.UpdatedAt,
	)
	var pgErr *pgconn.PgError
	testkit.Requiref(t, !(!errors.As(err, &pgErr) || pgErr.Code != "23503"), "mismatched project database error=%v, want foreign-key violation", err)
}
