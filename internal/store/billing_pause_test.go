package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"fugue/internal/model"
)

func TestBillingPauseTargetsUseBalanceAndPaidPlacement(t *testing.T) {
	offer := &model.RuntimePublicOffer{PriceBook: model.BillingPriceBook{CPUMicroCentsPerMilliCoreHour: 100}}
	free := *offer
	free.Free = true
	snapshot := TenantBillingSnapshot{
		Billings: []model.TenantBillingSummary{{TenantID: "tenant", Status: model.BillingStatusOverCap}, {TenantID: "positive", BalanceMicroCents: 1}},
		Runtimes: []model.Runtime{
			{ID: "shared", Type: model.RuntimeTypeManagedShared},
			{ID: "private", TenantID: "tenant", Type: model.RuntimeTypeManagedOwned},
			{ID: "public", TenantID: "owner", Type: model.RuntimeTypeManagedOwned, AccessMode: model.RuntimeAccessModePublic, PublicOffer: offer},
			{ID: "free", TenantID: "owner", Type: model.RuntimeTypeManagedOwned, AccessMode: model.RuntimeAccessModePublic, PublicOffer: &free},
		},
	}
	for _, runtime := range snapshot.Runtimes {
		snapshot.Apps = append(snapshot.Apps, model.App{
			ID: runtime.ID, TenantID: "tenant",
			Spec: model.AppSpec{RuntimeID: runtime.ID, Resources: &model.ResourceSpec{CPUMilliCores: 100}},
		})
	}
	snapshot.Apps = append(snapshot.Apps, model.App{ID: "positive-shared", TenantID: "positive", Spec: model.AppSpec{RuntimeID: "shared"}})
	targets := snapshot.BillingPauseTargets()
	if len(targets) != 2 || targets[0].ID != "shared" || targets[1].ID != "public" {
		t.Fatalf("unexpected billing pause candidates: %+v", targets)
	}
}

func TestBillingPausePostgresManualResume(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	ctx := context.Background()
	tenant := billingBatchPGTenant(t, s)
	project, err := s.CreateProject(tenant.ID, "billing", "")
	if err != nil {
		t.Fatal(err)
	}
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image: "registry.example/app:v1", Ports: []int{8080}, Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID,
		Resources: &model.ResourceSpec{CPUMilliCores: 25, MemoryMebibytes: 64},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.SetTenantBillingBalance(tenant.ID, 0, nil); err != nil {
		t.Fatal(err)
	}
	var before, after time.Time
	query := "SELECT last_accrued_at FROM fugue_tenant_billing WHERE tenant_id=$1"
	if err := s.db.QueryRow(query, tenant.ID).Scan(&before); err != nil {
		t.Fatal(err)
	}
	preview, err := s.PreviewTenantBillingSnapshot(ctx, []string{tenant.ID})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.db.QueryRow(query, tenant.ID).Scan(&after); err != nil || !before.Equal(after) {
		t.Fatalf("preview changed ledger: %v, %v, %v", before, after, err)
	}
	targets := preview.BillingPauseTargets()
	if len(targets) != 1 {
		t.Fatalf("expected one eligible app, got %+v", targets)
	}
	target := targets[0]
	if ok, err := s.BeginBillingPause(ctx, target, []string{"node"}); err != nil || !ok {
		t.Fatalf("begin pause: %v %v", ok, err)
	}
	if ok, err := s.BeginBillingPause(ctx, target, nil); err != nil || ok {
		t.Fatalf("duplicate pause: %v %v", ok, err)
	}
	active, err := s.BillingPauseTargets(ctx)
	if err != nil || len(active) != 1 || active[0].ID != app.ID || active[0].ProjectID != project.ID {
		t.Fatalf("controller reconciliation targets: %+v %v", active, err)
	}
	pausing, err := s.BillingWorkloadPauses(ctx, tenant.ID, project.ID, app.ID)
	if err != nil || len(pausing) != 1 || pausing[0].Phase != model.BillingWorkloadPausing {
		t.Fatalf("unverified pause should be visible as pausing: %+v %v", pausing, err)
	}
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
	if err := s.ResumeBillingWorkload(ctx, tenant.ID, app.ID, actor); !errors.Is(err, ErrConflict) {
		t.Fatalf("unverified shutdown allowed: %v", err)
	}
	observationErr := errors.New("runtime observation lost")
	if ok, err := s.RunBillingPause(ctx, tenant.ID, app.ID, func(ev *BillingPauseEvidence) (bool, error) {
		ev.Nodes = []string{"unverified-node"}
		return true, observationErr
	}); !ok || !errors.Is(err, observationErr) {
		t.Fatalf("failed observation result: %v %v", ok, err)
	}
	if err := s.ResumeBillingWorkload(ctx, tenant.ID, app.ID, actor); !errors.Is(err, ErrConflict) {
		t.Fatalf("failed observation recorded shutdown: %v", err)
	}
	if ok, err := s.RunBillingPause(ctx, tenant.ID, app.ID, func(ev *BillingPauseEvidence) (bool, error) {
		if len(ev.Nodes) != 1 || ev.Nodes[0] != "node" {
			t.Fatalf("shutdown lost node evidence: %v", ev.Nodes)
		}
		return true, nil
	}); err != nil || !ok {
		t.Fatalf("observe pause: %v %v", ok, err)
	}
	if err := s.ResumeBillingWorkload(ctx, tenant.ID, app.ID, actor); !errors.Is(err, ErrBillingBalanceDepleted) {
		t.Fatalf("resume during delinquency: %v", err)
	}
	if _, err := s.SetTenantBillingBalance(tenant.ID, 100, nil); err != nil {
		t.Fatal(err)
	}
	otherProject := model.Principal{TenantID: tenant.ID, ProjectID: "different", Scopes: actor.Scopes}
	if err := s.ResumeBillingWorkload(ctx, tenant.ID, app.ID, otherProject); !errors.Is(err, ErrBillingResumeForbidden) {
		t.Fatalf("project isolation: %v", err)
	}
	pauses, err := s.BillingWorkloadPauses(ctx, tenant.ID, "", "")
	if err != nil || len(pauses) != 1 || pauses[0].Phase != model.BillingWorkloadPaused {
		t.Fatalf("top-up should keep verified pause: %+v %v", pauses, err)
	}
	if err := s.ResumeBillingWorkload(ctx, tenant.ID, app.ID, actor); err != nil {
		t.Fatal(err)
	}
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
	if err != nil || result.Spec.Replicas != 1 || result.Spec.Image != app.Spec.Image {
		t.Fatalf("stored intent changed: %+v %v", result.Spec, err)
	}
}

func TestBillingPauseSnapshotIncludesManagedPostgres(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	tenant := billingBatchPGTenant(t, s)
	project, err := s.CreateProject(tenant.ID, "postgres-billing", "")
	if err != nil {
		t.Fatal(err)
	}
	service, err := s.CreateBackingService(tenant.ID, project.ID, "billing-db", "", model.BackingServiceSpec{
		Postgres: &model.AppPostgresSpec{RuntimeID: model.DefaultManagedRuntimeID, StorageSize: "1Gi"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.SetTenantBillingBalance(tenant.ID, 0, nil); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	for _, snapshotter := range []func(context.Context, []string) (TenantBillingSnapshot, error){
		s.PreviewTenantBillingSnapshot,
		s.GetTenantBillingSnapshot,
	} {
		snapshot, err := snapshotter(ctx, []string{tenant.ID})
		if err != nil {
			t.Fatal(err)
		}
		targets := snapshot.BillingPauseTargets()
		if len(targets) != 1 || targets[0].ID != service.ID || targets[0].Kind != model.BillingWorkloadPostgres {
			t.Fatalf("expected a managed PostgreSQL pause candidate, got %+v", targets)
		}
	}
}
