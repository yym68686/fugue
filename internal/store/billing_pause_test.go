package store

import (
	"context"
	"errors"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"testing"
	"time"
)

func TestBillingPauseTargetsUseBalanceAndPaidPlacement(t *testing.T) {
	offer := &model.RuntimePublicOffer{PriceBook: model.BillingPriceBook{CPUMicroCentsPerMilliCoreHour: 100}}
	free := *offer
	free.Free = true
	snapshot := TenantBillingSnapshot{Billings: []model.TenantBillingSummary{{TenantID: "tenant", Status: model.BillingStatusOverCap}, {TenantID: "positive", BalanceMicroCents: 1}}, Runtimes: []model.Runtime{{ID: "shared", Type: model.RuntimeTypeManagedShared}, {ID: "private", TenantID: "tenant", Type: model.RuntimeTypeManagedOwned}, {ID: "public", TenantID: "owner", Type: model.RuntimeTypeManagedOwned, AccessMode: model.RuntimeAccessModePublic, PublicOffer: offer}, {ID: "free", TenantID: "owner", Type: model.RuntimeTypeManagedOwned, AccessMode: model.RuntimeAccessModePublic, PublicOffer: &free}}}
	for _, runtime := range snapshot.Runtimes {
		snapshot.Apps = append(snapshot.Apps, model.App{ID: runtime.ID, TenantID: "tenant", Spec: model.AppSpec{RuntimeID: runtime.ID, Resources: &model.ResourceSpec{CPUMilliCores: 100}}})
	}
	snapshot.Apps = append(snapshot.Apps, model.App{ID: "positive-shared", TenantID: "positive", Spec: model.AppSpec{RuntimeID: "shared"}})
	targets := snapshot.BillingPauseTargets()
	testkit.Requiref(t, !(len(targets) != 2 || targets[0].ID != "shared" || targets[1].ID != "public"), "unexpected billing pause candidates: %+v", targets)
}

func TestAppRuntimeControlStatesScopeTenantAccessHoldToAppOwner(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	ctx := context.Background()
	tenant := billingBatchPGTenant(t, s)
	project := mustCreateProject(t, s, tenant.ID, "runtime-controls", "")
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{Image: "registry.example/demo:v1", Ports: []int{8080}, Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID})
	mustNoErr(t, err)

	states, err := s.AppRuntimeControlStates(ctx, []model.App{app})
	testkit.NoErr(t, err)
	if state, found := states[app.ID]; !found || state.TenantAccessHeld || state.BillingPausePhase != "" {
		t.Fatalf("active tenant has unexpected app runtime controls: %+v", state)
	}
	mustNoErr(t, s.SetTenantAccessHold(ctx, tenant.ID, true))
	states, err = s.AppRuntimeControlStates(ctx, []model.App{app})
	testkit.NoErr(t, err)
	if state := states[app.ID]; !state.TenantAccessHeld || state.BillingPausePhase != "" {
		t.Fatalf("tenant access hold was not reflected for its app: %+v", state)
	}

	testkit.NoErr(t, s.SetTenantAccessHold(ctx, tenant.ID, false))
	testkit.NoErr(t, s.SyncTenantHeldAppStatus(app, "paused_for_access", 0, "expired observation"))
	after := testkit.Must(s.GetApp(app.ID))(t)
	if after.Status.Phase != app.Status.Phase {
		t.Fatalf("stale observation overrode restored access: %+v", after.Status)
	}
	testkit.NoErr(t, s.SetTenantAccessHold(ctx, tenant.ID, true))
	foreign := app
	foreign.TenantID = "another-tenant"
	states, err = s.AppRuntimeControlStates(ctx, []model.App{foreign})
	testkit.NoErr(t, err)
	if len(states) != 0 {
		t.Fatalf("tenant hold escaped its owner: %+v", states)
	}
}

func TestBillingPausePostgresManualResume(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	ctx := context.Background()
	tenant := billingBatchPGTenant(t, s)
	project := mustCreateProject(t, s, tenant.ID, "billing", "")
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{Image: "registry.example/app:v1", Ports: []int{8080}, Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID, Resources: &model.ResourceSpec{CPUMilliCores: 25, MemoryMebibytes: 64}})
	mustNoErr(t, err)
	testkit.NoErr(t, testkit.Err(s.SetTenantBillingBalance(tenant.ID, 0, nil)))
	var before, after time.Time
	query := "SELECT last_accrued_at FROM fugue_tenant_billing WHERE tenant_id=$1"
	mustNoErr(t, s.db.QueryRow(query, tenant.ID).Scan(&before))
	preview, err := s.PreviewTenantBillingSnapshot(ctx, []string{tenant.ID})
	mustNoErr(t, err)
	if err := s.db.QueryRow(query, tenant.ID).Scan(&after); err != nil || !before.Equal(after) {
		t.Fatalf("preview changed ledger: %v, %v, %v", before, after, err)
	}
	targets := preview.BillingPauseTargets()
	testkit.Requiref(t, len(targets) == 1, "expected one eligible app, got %+v", targets)
	target := targets[0]
	if ok, err := s.BeginBillingPause(ctx, target, []string{"node"}); err != nil || !ok {
		t.Fatalf("begin pause: %v %v", ok, err)
	}
	if ok, err := s.BeginBillingPause(ctx, target, nil); err != nil || ok {
		t.Fatalf("duplicate pause: %v %v", ok, err)
	}
	assertPhase := func(want string) {
		t.Helper()
		states, err := s.AppRuntimeControlStates(ctx, []model.App{app, {ID: "other", TenantID: app.TenantID}})
		if err != nil || states[app.ID].BillingPausePhase != want || states["other"].BillingPausePhase != "" {
			t.Fatalf("billing intent %q: %v %v", want, states, err)
		}
		unrelated := app
		unrelated.TenantID = "unrelated"
		if other, err := s.AppRuntimeControlStates(ctx, []model.App{unrelated}); err != nil || len(other) != 0 {
			t.Fatalf("unexpected tenant billing pauses: %v %v", other, err)
		}
	}
	assertPhase(model.BillingWorkloadPausing)
	active, err := s.BillingPauseTargets(ctx)
	testkit.Requiref(t, !(err != nil || len(active) != 1 || active[0].ID != app.ID || active[0].ProjectID != project.ID), "controller reconciliation targets: %+v %v", active, err)
	pausing, err := s.BillingWorkloadPauses(ctx, tenant.ID, project.ID, app.ID)
	testkit.Requiref(t, !(err != nil || len(pausing) != 1 || pausing[0].Phase != model.BillingWorkloadPausing), "unverified pause should be visible as pausing: %+v %v", pausing, err)
	if unrelated, err := s.BillingWorkloadPauses(ctx, tenant.ID, "another-project", app.ID); err != nil || len(unrelated) != 0 {
		t.Fatalf("pause escaped its project: %+v %v", unrelated, err)
	}
	if held, err := s.BillingWorkloadHeld(ctx, tenant.ID, app.ID); err != nil || !held {
		t.Fatalf("active episode not reported held: %v %v", held, err)
	}
	if held, err := s.BillingWorkloadHeld(ctx, "another-tenant", app.ID); err != nil || held {
		t.Fatalf("hold escaped its tenant: %v %v", held, err)
	}
	actor := model.Principal{TenantID: tenant.ID, Scopes: map[string]struct{}{"app.scale": {}}}
	testkit.ErrIs(t, s.ResumeBillingWorkload(ctx, tenant.ID, app.ID, actor), ErrConflict, "unverified shutdown allowed")
	observationErr := errors.New("runtime observation lost")
	if ok, err := s.RunBillingPause(ctx, tenant.ID, app.ID, func(ev *BillingPauseEvidence) (bool, error) {
		ev.Nodes = []string{"unverified-node"}
		return true, observationErr
	}); !ok || !errors.Is(err, observationErr) {
		t.Fatalf("failed observation result: %v %v", ok, err)
	}
	testkit.ErrIs(t, s.ResumeBillingWorkload(ctx, tenant.ID, app.ID, actor), ErrConflict, "failed observation recorded shutdown")
	if ok, err := s.RunBillingPause(ctx, tenant.ID, app.ID, func(ev *BillingPauseEvidence) (bool, error) {
		testkit.Requiref(t, !(len(ev.Nodes) != 1 || ev.Nodes[0] != "node"), "shutdown lost node evidence: %v", ev.Nodes)
		return true, nil
	}); err != nil || !ok {
		t.Fatalf("observe pause: %v %v", ok, err)
	}
	assertPhase(model.BillingWorkloadPaused)
	mustNoErr(t, s.SetTenantAccessHold(ctx, tenant.ID, true))
	both, err := s.AppRuntimeControlStates(ctx, []model.App{app})
	mustNoErr(t, err)
	if !both[app.ID].TenantAccessHeld || both[app.ID].BillingPausePhase != model.BillingWorkloadPaused {
		t.Fatalf("independent controls lost their state: %+v", both)
	}
	mustNoErr(t, s.SetTenantAccessHold(ctx, tenant.ID, false))
	assertPhase(model.BillingWorkloadPaused)
	testkit.ErrIs(t, s.ResumeBillingWorkload(ctx, tenant.ID, app.ID, actor), ErrBillingBalanceDepleted, "resume during delinquency")
	testkit.NoErr(t, testkit.Err(s.SetTenantBillingBalance(tenant.ID, 100, nil)))
	otherProject := model.Principal{TenantID: tenant.ID, ProjectID: "different", Scopes: actor.Scopes}
	testkit.ErrIs(t, s.ResumeBillingWorkload(ctx, tenant.ID, app.ID, otherProject), ErrBillingResumeForbidden, "project isolation")
	pauses, err := s.BillingWorkloadPauses(ctx, tenant.ID, "", "")
	testkit.Requiref(t, !(err != nil || len(pauses) != 1 || pauses[0].Phase != model.BillingWorkloadPaused), "top-up should keep verified pause: %+v %v", pauses, err)
	assertPhase(model.BillingWorkloadPaused)
	mustNoErr(t, s.ResumeBillingWorkload(ctx, tenant.ID, app.ID, actor))
	assertPhase("")
	if held, err := s.BillingWorkloadHeld(ctx, tenant.ID, app.ID); err != nil || held {
		t.Fatalf("resumed episode still reported held: %v %v", held, err)
	}
	if ok, err := s.RunBillingPause(ctx, tenant.ID, app.ID, func(*BillingPauseEvidence) (bool, error) {
		t.Fatal("resume must fence out obsolete reconciliation")
		return false, nil
	}); err != nil || ok {
		t.Fatalf("reconcile after resume: %v %v", ok, err)
	}
	if ok, err := s.BeginBillingPause(ctx, target, nil); err != nil || ok {
		t.Fatalf("stale preview paused a funded app: %v %v", ok, err)
	}
	result, err := s.GetApp(app.ID)
	testkit.Requiref(t, !(err != nil || result.Spec.Replicas != 1 || result.Spec.Image != app.Spec.Image), "stored intent changed: %+v %v", result.Spec, err)
}

func TestBillingPauseSnapshotIncludesManagedPostgres(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	tenant := billingBatchPGTenant(t, s)
	project := mustCreateProject(t, s, tenant.ID, "postgres-billing", "")
	service := testkit.Must(s.CreateBackingService(tenant.ID, project.ID, "billing-db", "", model.BackingServiceSpec{Postgres: &model.AppPostgresSpec{RuntimeID: model.DefaultManagedRuntimeID, StorageSize: "1Gi"}}))(t)
	testkit.NoErr(t, testkit.Err(s.SetTenantBillingBalance(tenant.ID, 0, nil)))
	ctx := t.Context()
	for _, snapshotter := range []func(context.Context, []string) (TenantBillingSnapshot, error){s.PreviewTenantBillingSnapshot, s.GetTenantBillingSnapshot} {
		snapshot := testkit.Must(snapshotter(ctx, []string{tenant.ID}))(t)
		targets := snapshot.BillingPauseTargets()
		testkit.Requiref(t, !(len(targets) != 1 || targets[0].ID != service.ID || targets[0].Kind != model.BillingWorkloadPostgres), "expected a managed PostgreSQL pause candidate, got %+v", targets)
	}
}
