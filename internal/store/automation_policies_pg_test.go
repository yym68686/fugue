package store

import (
	"encoding/json"
	"errors"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"github.com/DATA-DOG/go-sqlmock"
	"testing"
	"time"
)

func TestPostgresAutomationPolicyLifecycleUsesParentLocksAndGenerationCAS(t *testing.T) {
	db, mock := testkit.Must2(sqlmock.New())(t)
	defer db.Close()
	stateStore := &Store{db: db, databaseURL: "postgres://automation-test", dbReady: true}
	baseTime := time.Date(2026, 7, 28, 8, 0, 0, 0, time.UTC)
	input := testAutomationPolicy("tenant_a", "project_a", "API Recovery")
	input.ID = "automation_policy_test"
	normalized := testkit.Must(normalizeAutomationPolicyForStore(input))(t)
	createdRow := normalized
	createdRow.Generation = 1
	createdRow.CreatedAt = baseTime
	createdRow.UpdatedAt = baseTime
	mock.ExpectBegin()
	mock.ExpectQuery(`(?s)SELECT id\s+FROM fugue_tenants\s+WHERE id = \$1\s+FOR KEY SHARE`).WithArgs(input.TenantID).WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(input.TenantID))
	mock.ExpectQuery(`(?s)SELECT tenant_id, delete_requested_at\s+FROM fugue_projects\s+WHERE id = \$1\s+FOR KEY SHARE`).WithArgs(input.ProjectID).WillReturnRows(sqlmock.NewRows([]string{"tenant_id", "delete_requested_at"}).AddRow(input.TenantID, nil))
	mock.ExpectQuery(`SELECT EXISTS.*FROM fugue_operations WHERE type='project-transfer'.*project_id`).WithArgs(input.ProjectID).WillReturnRows(sqlmock.NewRows([]string{"active"}).AddRow(false))
	mock.ExpectQuery(`(?s)INSERT INTO fugue_automation_policies .*RETURNING`).WithArgs(input.ID, input.TenantID, input.ProjectID, normalized.Name, normalized.Description, normalized.Kind, normalized.OwnerType, normalized.Scope.Type, normalized.Scope.ID, normalized.Mode, normalized.Priority, normalized.Managed, normalized.SourceRef, sqlmock.AnyArg(), int64(1), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg()).WillReturnRows(automationPolicySQLRows(t, createdRow))
	mock.ExpectCommit()
	created := testkit.Must(stateStore.CreateAutomationPolicy(input))(t)
	testkit.Requiref(t, !(created.ID != input.ID || created.Generation != 1), "created policy=%+v", created)
	update := created
	update.Name = "API Recovery Shadow"
	update.Mode = model.GatePolicyModeShadow
	updatedRow := update
	updatedRow.Generation = 2
	updatedRow.UpdatedAt = baseTime.Add(time.Minute)
	mock.ExpectBegin()
	mock.ExpectQuery(`(?s)SELECT id\s+FROM fugue_tenants\s+WHERE id = \$1\s+FOR KEY SHARE`).WithArgs(update.TenantID).WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(update.TenantID))
	mock.ExpectQuery(`(?s)SELECT tenant_id, delete_requested_at\s+FROM fugue_projects\s+WHERE id = \$1\s+FOR KEY SHARE`).WithArgs(update.ProjectID).WillReturnRows(sqlmock.NewRows([]string{"tenant_id", "delete_requested_at"}).AddRow(update.TenantID, nil))
	mock.ExpectQuery(`SELECT EXISTS.*FROM fugue_operations WHERE type='project-transfer'.*project_id`).WithArgs(update.ProjectID).WillReturnRows(sqlmock.NewRows([]string{"active"}).AddRow(false))
	mock.ExpectQuery(`(?s)SELECT .*FROM fugue_automation_policies\s+WHERE id = \$1 AND tenant_id = \$2 FOR UPDATE`).WithArgs(created.ID, created.TenantID).WillReturnRows(automationPolicySQLRows(t, createdRow))
	mock.ExpectQuery(`(?s)UPDATE fugue_automation_policies\s+SET .*WHERE id = \$1 AND generation = \$14\s+RETURNING`).WithArgs(created.ID, update.Name, update.Description, update.Kind, update.Scope.Type, update.Scope.ID, update.Mode, update.Priority, update.SourceRef, sqlmock.AnyArg(), int64(2), sqlmock.AnyArg(), sqlmock.AnyArg(), int64(1)).WillReturnRows(automationPolicySQLRows(t, updatedRow))
	mock.ExpectCommit()
	updated := testkit.Must(stateStore.UpdateAutomationPolicy(update, created.TenantID, false, 1))(t)
	testkit.Requiref(t, !(updated.Generation != 2 || updated.Mode != model.GatePolicyModeShadow), "updated policy=%+v", updated)
	mock.ExpectBegin()
	mock.ExpectQuery(`(?s)SELECT id\s+FROM fugue_tenants\s+WHERE id = \$1\s+FOR KEY SHARE`).WithArgs(updated.TenantID).WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(updated.TenantID))
	mock.ExpectQuery(`(?s)SELECT tenant_id, delete_requested_at\s+FROM fugue_projects\s+WHERE id = \$1\s+FOR KEY SHARE`).WithArgs(updated.ProjectID).WillReturnRows(sqlmock.NewRows([]string{"tenant_id", "delete_requested_at"}).AddRow(updated.TenantID, nil))
	mock.ExpectQuery(`SELECT EXISTS.*FROM fugue_operations WHERE type='project-transfer'.*project_id`).WithArgs(updated.ProjectID).WillReturnRows(sqlmock.NewRows([]string{"active"}).AddRow(false))
	mock.ExpectQuery(`(?s)SELECT .*FROM fugue_automation_policies\s+WHERE id = \$1 AND tenant_id = \$2 FOR UPDATE`).WithArgs(updated.ID, updated.TenantID).WillReturnRows(automationPolicySQLRows(t, updatedRow))
	mock.ExpectRollback()
	if _, err := stateStore.UpdateAutomationPolicy(updated, updated.TenantID, false, 1); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale update error=%v, want conflict", err)
	}
	mock.ExpectBegin()
	mock.ExpectQuery(`(?s)SELECT .*FROM fugue_automation_policies\s+WHERE id = \$1 AND tenant_id = \$2 FOR UPDATE`).WithArgs(updated.ID, updated.TenantID).WillReturnRows(automationPolicySQLRows(t, updatedRow))
	mock.ExpectExec(`(?s)DELETE FROM fugue_automation_policies\s+WHERE id = \$1 AND generation = \$2`).WithArgs(updated.ID, int64(2)).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()
	removed := testkit.Must(stateStore.DeleteAutomationPolicy(updated.ID, updated.TenantID, false, 2))(t)
	testkit.Requiref(t, !(removed.ID != updated.ID || removed.Generation != updated.Generation), "removed policy=%+v", removed)
	mustNoErr(t, mock.ExpectationsWereMet())
}

func TestPostgresAutomationPolicyReadsPreserveTenantAndProjectFilters(t *testing.T) {
	db, mock, err := sqlmock.New()
	mustNoErr(t, err)
	defer db.Close()
	stateStore := &Store{db: db, databaseURL: "postgres://automation-test", dbReady: true}
	policy := testAutomationPolicy("tenant_a", "project_a", "Recovery")
	policy.ID = "automation_policy_read"
	policy.Generation = 1
	policy.CreatedAt = time.Date(2026, 7, 28, 8, 0, 0, 0, time.UTC)
	policy.UpdatedAt = policy.CreatedAt
	mock.ExpectQuery(`(?s)FROM fugue_automation_policies\s+WHERE owner_type = 'user' AND managed = FALSE AND tenant_id = \$1 AND project_id = \$2`).WithArgs(policy.TenantID, policy.ProjectID).WillReturnRows(automationPolicySQLRows(t, policy))
	policies, err := stateStore.ListAutomationPolicies(AutomationPolicyFilter{TenantID: policy.TenantID, ProjectID: policy.ProjectID})
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(policies) != 1 || policies[0].ID != policy.ID), "tenant/project list=%+v", policies)
	mock.ExpectQuery(`(?s)FROM fugue_automation_policies\s+WHERE owner_type = 'user' AND managed = FALSE AND project_id = \$1`).WithArgs(policy.ProjectID).WillReturnRows(automationPolicySQLRows(t, policy))
	policies, err = stateStore.ListAutomationPolicies(AutomationPolicyFilter{ProjectID: policy.ProjectID, PlatformAdmin: true})
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(policies) != 1 || policies[0].ID != policy.ID), "admin project list=%+v", policies)
	mock.ExpectQuery(`(?s)FROM fugue_automation_policies\s+WHERE id = \$1`).WithArgs(policy.ID).WillReturnRows(automationPolicySQLRows(t, policy))
	adminPolicy, err := stateStore.GetAutomationPolicy(policy.ID, "tenant_other", true)
	testkit.Requiref(t, !(err != nil || adminPolicy.ID != policy.ID), "platform-admin get error=%v policy=%+v", err, adminPolicy)
	mock.ExpectQuery(`(?s)FROM fugue_automation_policies\s+WHERE id = \$1 AND tenant_id = \$2`).WithArgs(policy.ID, "tenant_other").WillReturnRows(automationPolicySQLRows(t))
	if _, err := stateStore.GetAutomationPolicy(policy.ID, "tenant_other", false); !errors.Is(err, ErrNotFound) {
		t.Fatalf("tenant-scoped get error=%v, want not found", err)
	}
	mustNoErr(t, mock.ExpectationsWereMet())
}

func TestPostgresAutomationPolicyCreateRejectsDeletingProject(t *testing.T) {
	db, mock := testkit.Must2(sqlmock.New())(t)
	defer db.Close()
	stateStore := &Store{db: db, databaseURL: "postgres://automation-test", dbReady: true}
	policy := testAutomationPolicy("tenant_a", "project_a", "Recovery")
	deleteRequestedAt := time.Date(2026, 7, 28, 8, 0, 0, 0, time.UTC)
	mock.ExpectBegin()
	mock.ExpectQuery(`(?s)SELECT id\s+FROM fugue_tenants\s+WHERE id = \$1\s+FOR KEY SHARE`).WithArgs(policy.TenantID).WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(policy.TenantID))
	mock.ExpectQuery(`(?s)SELECT tenant_id, delete_requested_at\s+FROM fugue_projects\s+WHERE id = \$1\s+FOR KEY SHARE`).WithArgs(policy.ProjectID).WillReturnRows(sqlmock.NewRows([]string{"tenant_id", "delete_requested_at"}).AddRow(policy.TenantID, deleteRequestedAt))
	mock.ExpectRollback()
	if _, err := stateStore.CreateAutomationPolicy(policy); !errors.Is(err, ErrConflict) {
		t.Fatalf("create in deleting project error=%v, want conflict", err)
	}
	mustNoErr(t, mock.ExpectationsWereMet())
}

func automationPolicySQLRows(t *testing.T, policies ...model.AutomationPolicy) *sqlmock.Rows {
	t.Helper()
	rows := sqlmock.NewRows([]string{"id", "tenant_id", "project_id", "name", "description", "kind", "owner_type", "scope_type", "scope_id", "mode", "priority", "managed", "source_ref", "rules_json", "generation", "metadata_json", "created_at", "updated_at"})
	for _, policy := range policies {
		rulesJSON := testkit.Must(json.Marshal(policy.Rules))(t)
		metadataJSON := testkit.Must(json.Marshal(policy.Metadata))(t)
		var projectID any
		if policy.ProjectID != "" {
			projectID = policy.ProjectID
		}
		rows.AddRow(policy.ID, policy.TenantID, projectID, policy.Name, policy.Description, policy.Kind, policy.OwnerType, policy.Scope.Type, policy.Scope.ID, policy.Mode, policy.Priority, policy.Managed, policy.SourceRef, rulesJSON, policy.Generation, metadataJSON, policy.CreatedAt, policy.UpdatedAt)
	}
	return rows
}
