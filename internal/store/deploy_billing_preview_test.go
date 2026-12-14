package store

import (
	"context"
	"errors"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"testing"
)

func TestDeployBillingPreviewPostgresReadOnly(t *testing.T) {
	s := billingBatchPGStore(t)
	// This fixture runs after the same explicit migrations as import persistence.
	prepareImportBuildPostgres(t, s)
	app, op := importBuildFixture(t, s)
	testkit.NoErr(t, testkit.Err(s.FailManagedOperationGuarded(op, errors.New("fixture complete"))))
	resources := model.DefaultManagedAppResources()
	spec := app.Spec
	spec.Resources = &resources
	testkit.NoErr(t, testkit.Err(s.db.Exec(`UPDATE fugue_tenant_billing SET balance_microcents=0 WHERE tenant_id=$1`, app.TenantID)))
	snapshot := func() string {
		t.Helper()
		var result string
		mustNoErr(t, s.db.QueryRow(`SELECT row_to_json(b)::text || ':' || (SELECT count(*)::text FROM fugue_billing_events WHERE tenant_id=$1) || ':' || (SELECT count(*)::text FROM fugue_operations WHERE app_id=$2) FROM fugue_tenant_billing b WHERE tenant_id=$1`, app.TenantID, app.ID).Scan(&result))
		return result
	}
	before := snapshot()
	if err := s.CheckDeployBilling(context.Background(), app.ID, spec); !errors.Is(err, ErrBillingBalanceDepleted) {
		t.Fatal("read-only preview admitted unpaid resources", err)
	}
	testkit.Require(t, snapshot() == before, "preview changed billing or operations")
	if _, err := s.CreateOperation(model.Operation{TenantID: app.TenantID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &spec}); !errors.Is(err, ErrBillingBalanceDepleted) {
		t.Fatal("preview differs from admission", err)
	}
	testkit.NoErr(t, testkit.Err(s.TopUpTenantBilling(app.TenantID, 1000, "fund release")))
	before = snapshot()
	mustNoErr(t, s.CheckDeployBilling(context.Background(), app.ID, spec))
	testkit.Require(t, snapshot() == before, "funded preview wrote billing")
	testkit.NoErr(t, testkit.Err(s.CreateOperation(model.Operation{TenantID: app.TenantID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &spec})))
}
