package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func billingBatchPGStore(t *testing.T) *Store {
	t.Helper()
	address := os.Getenv("FUGUE_TEST_DATABASE_URL")
	if address == "" {
		t.Skip("set FUGUE_TEST_DATABASE_URL for disposable PostgreSQL integration")
	}
	u, err := url.Parse(address)
	testkit.Require(t, !(err != nil || u.Hostname() != "127.0.0.1" || !strings.Contains(u.Path, "fugue_test")), "requires a disposable loopback fugue_test database")
	db, err := sql.Open("pgx", address)
	mustNoErr(t, err)
	t.Cleanup(func() { db.Close() })
	return &Store{db: db, databaseURL: address}
}

func billingBatchPGTenant(t *testing.T, s *Store) model.Tenant {
	t.Helper()
	tenant := mustCreateTenant(t, s, model.NewID("billing_batch_test"))
	t.Cleanup(func() {
		if _, err := s.db.Exec(`DELETE FROM fugue_tenants WHERE id = $1`, tenant.ID); err != nil {
			t.Error(err)
		}
	})
	return tenant
}

func TestBillingBatchPostgresPreservesAccrualAndCredits(t *testing.T) {
	s := billingBatchPGStore(t)
	ctx := context.Background()
	owner := billingBatchPGTenant(t, s)
	consumer := billingBatchPGTenant(t, s)
	idle := billingBatchPGTenant(t, s)
	runtime, _, err := s.CreateRuntime(owner.ID, model.NewID("public"), model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	offer, err := normalizeRuntimePublicOffer(model.RuntimePublicOffer{
		ReferenceBundle:                 model.BillingResourceSpec{CPUMilliCores: 2000, MemoryMebibytes: 4096, StorageGibibytes: 30},
		ReferenceMonthlyPriceMicroCents: 400 * microCentsPerCent,
	})
	mustNoErr(t, err)
	offerJSON, _ := json.Marshal(offer)
	if _, err := s.db.Exec(`UPDATE fugue_runtimes SET access_mode = 'public', public_offer_json = $2 WHERE id = $1`, runtime.ID, offerJSON); err != nil {
		t.Fatal(err)
	}
	project := mustCreateProject(t, s, consumer.ID, "billing", "")
	app, err := s.CreateApp(consumer.ID, project.ID, "public-app", "", model.AppSpec{
		Image: "registry.example/app:v1", Ports: []int{8080}, Replicas: 2, RuntimeID: runtime.ID,
		Resources: &model.ResourceSpec{CPUMilliCores: 250, MemoryMebibytes: 512},
	})
	mustNoErr(t, err)
	app.Status.CurrentRuntimeID = runtime.ID
	app.Status.CurrentReplicas = 2
	app.Status.LastMessage = strings.Repeat("operation output ", 2048)
	app.Status.LastFailedOperation = &model.AppOperationFailure{
		ID: "older-failure", Type: "deploy", UpdatedAt: time.Now().UTC().Add(-3 * time.Hour),
		ErrorMessage: strings.Repeat("diagnostic output ", 4096), ResultMessage: "previous deployment diagnostics",
	}
	app.Spec.Workspace = &model.AppWorkspaceSpec{StorageSize: "3Gi"}
	app.Spec.Env = map[string]string{"CONFIG": "private"}
	app.Spec.Files = []model.AppFile{{Path: "/config.txt", Content: strings.Repeat("config", 1024), Secret: true}}
	app.Spec.PersistentStorage = &model.AppPersistentStorageSpec{
		Mode: model.AppPersistentStorageModeMovableRWO, StorageSize: "4Gi",
		Mounts: []model.AppPersistentStorageMount{
			{Kind: "file", Path: "/data/config", SeedContent: strings.Repeat("private", 8192), Secret: true, Mode: 0600},
			{Kind: "directory", Path: "/data/files"},
		},
	}
	spec, _ := json.Marshal(app.Spec)
	status, _ := json.Marshal(app.Status)
	if _, err := s.db.Exec(`UPDATE fugue_apps SET status_json = $2, spec_json = $3 WHERE id = $1`, app.ID, status, spec); err != nil {
		t.Fatal(err)
	}
	stale := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Microsecond)
	tx, err := s.db.BeginTx(ctx, nil)
	mustNoErr(t, err)
	defer tx.Rollback()
	seed := make([]model.TenantBilling, 0, 3)
	for _, tenant := range []model.Tenant{owner, consumer, idle} {
		record := defaultTenantBilling(tenant.ID, stale)
		record.ManagedCap = model.BillingResourceSpec{}
		record.BalanceMicroCents = 10_000 * microCentsPerCent
		seed = append(seed, record)
		mustNoErr(t, s.pgUpdateTenantBillingRecordTx(ctx, tx, record))
	}
	for i := 0; i < 16; i++ {
		event := newTenantBillingBalanceAdjustedEvent(consumer.ID, 0, seed[1].BalanceMicroCents, stale.Add(time.Duration(i)*time.Second), nil)
		mustNoErr(t, s.pgInsertTenantBillingEventTx(ctx, tx, event))
	}
	mustNoErr(t, tx.Commit())
	tx, err = s.db.BeginTx(ctx, nil)
	mustNoErr(t, err)
	inputs, err := s.pgLoadBillingSummaryInputsTx(ctx, tx, []string{consumer.ID})
	tx.Rollback()
	testkit.Requiref(t, !(err != nil || len(inputs.Apps) != 1), "billing snapshot inputs: %v", err)
	testkit.Require(t, !(len(inputs.Apps[0].Spec.Env) != 0 || len(inputs.Apps[0].Spec.Files) != 0), "billing snapshot transferred unrelated secret config")
	testkit.Require(t, !(inputs.Apps[0].Spec.Workspace == nil || inputs.Apps[0].Spec.Workspace.StorageSize != "3Gi"), "billing snapshot dropped storage accounting input")
	projectedStorage := inputs.Apps[0].Spec.PersistentStorage
	testkit.Require(t, !(projectedStorage == nil || len(projectedStorage.Mounts) != 2 || projectedStorage.Mounts[0].SeedContent != ""), "billing snapshot retained mounted executable configuration")
	expectedStorage := *app.Spec.PersistentStorage
	expectedStorage.Mounts = append([]model.AppPersistentStorageMount(nil), expectedStorage.Mounts...)
	expectedStorage.Mounts[0].SeedContent = ""
	testkit.Require(t, !(!reflect.DeepEqual(*projectedStorage, expectedStorage) || appEffectiveResources(inputs.Apps[0].Spec) != appEffectiveResources(app.Spec)), "billing projection changed storage settings or commitment")
	projectedStatus := inputs.Apps[0].Status
	testkit.Require(t, !(projectedStatus.LastMessage != "" || projectedStatus.LastFailedOperation == nil ||
		projectedStatus.LastFailedOperation.ErrorMessage != "" || projectedStatus.LastFailedOperation.ResultMessage != ""), "billing input transferred operation diagnostic payloads")
	testkit.Require(t, !(projectedStatus.CurrentRuntimeID != app.Status.CurrentRuntimeID || projectedStatus.CurrentReplicas != app.Status.CurrentReplicas ||
		projectedStatus.LastFailedOperation.ID != app.Status.LastFailedOperation.ID ||
		!projectedStatus.LastFailedOperation.UpdatedAt.Equal(app.Status.LastFailedOperation.UpdatedAt)), "billing input changed accounting or failure identity")
	mustNoErr(t, s.WarmBillingStatements(ctx, 2))
	started := time.Now()
	result, missing, err := s.GetTenantBillingSummaries(ctx, []string{owner.ID, consumer.ID, "absent", idle.ID, consumer.ID})
	mustNoErr(t, err)
	t.Logf("three-tenant complete billing transaction: %s", time.Since(started))
	testkit.Requiref(t, !(len(result) != 3 || !reflect.DeepEqual(missing, []string{"absent"}) || result[0].TenantID != owner.ID || result[1].TenantID != consumer.ID), "incorrect coverage/order: %+v missing=%v", result, missing)
	testkit.Requiref(t, !(result[0].AppCount != 0 || result[1].AppCount != 1 || result[2].AppCount != 0), "incorrect per-tenant application counts: %+v", result)
	transfer := result[1].HourlyRateMicroCents * result[1].LastAccruedAt.Sub(stale).Nanoseconds() / int64(time.Hour)
	if transfer <= 0 || result[1].BalanceMicroCents != seed[1].BalanceMicroCents-transfer || result[0].BalanceMicroCents != seed[0].BalanceMicroCents+transfer {
		t.Fatalf("unbalanced public runtime transfer %d: owner=%d consumer=%d", transfer, result[0].BalanceMicroCents, result[1].BalanceMicroCents)
	}
	if len(result[1].Events) != billingHistoryLimit || result[1].Events[0].Type != model.BillingEventTypePublicRuntimeDebit || result[0].Events[0].Type != model.BillingEventTypePublicRuntimeCredit {
		t.Fatalf("missing/truncated events: owner=%+v consumer=%+v", result[0].Events, result[1].Events)
	}
	var persisted int64
	if err := s.db.QueryRow(`SELECT balance_microcents FROM fugue_tenant_billing WHERE tenant_id = $1`, owner.ID).Scan(&persisted); err != nil || persisted != result[0].BalanceMicroCents {
		t.Fatalf("owner credit not committed: %d %v", persisted, err)
	}
	// Compare with the original PostgreSQL accrual path at exactly the same
	// instant, restoring the pre-call ledgers only within a rolled-back test tx.
	tx, err = s.db.BeginTx(ctx, nil)
	mustNoErr(t, err)
	defer tx.Rollback()
	for _, record := range seed {
		mustNoErr(t, s.pgUpdateTenantBillingRecordTx(ctx, tx, record))
	}
	if _, err := tx.Exec(`DELETE FROM fugue_billing_events WHERE tenant_id = ANY($1::text[]) AND type IN ('public-runtime-debit', 'public-runtime-credit')`, []string{consumer.ID, owner.ID}); err != nil {
		t.Fatal(err)
	}
	record, state, index, err := s.pgAccrueTenantBillingTx(ctx, tx, consumer.ID, result[1].LastAccruedAt)
	mustNoErr(t, err)
	legacy := buildTenantBillingSummaryWithIndex(&state, index, record)
	actual := result[1]
	for i := range legacy.Events {
		if legacy.Events[i].Type == model.BillingEventTypePublicRuntimeDebit {
			legacy.Events[i].ID = actual.Events[i].ID
		}
	}
	testkit.Requiref(t, reflect.DeepEqual(legacy, actual), "batch differs from original accrual:\nlegacy=%+v\nbatch=%+v", legacy, actual)
	mustNoErr(t, tx.Rollback())
	// A failed event write must roll back the earlier bulk ledger update.
	tx, _ = s.db.BeginTx(ctx, nil)
	defer tx.Rollback()
	corrupt := seed[0]
	corrupt.BalanceMicroCents = -99
	err = s.pgPersistBillingBatchTx(ctx, tx, []model.TenantBilling{corrupt}, []model.TenantBillingEvent{{ID: model.NewID("bad_event"), TenantID: "absent", Type: "top-up", CreatedAt: time.Now()}})
	testkit.Require(t, err != nil, "expected FK failure")
	tx.Rollback()
	if err := s.db.QueryRow(`SELECT balance_microcents FROM fugue_tenant_billing WHERE tenant_id = $1`, owner.ID).Scan(&persisted); err != nil || persisted != result[0].BalanceMicroCents {
		t.Fatalf("failed transaction changed owner balance: %d %v", persisted, err)
	}
}

func TestBillingBatchPostgresConcurrentTopupsAndBoundedRead(t *testing.T) {
	s := billingBatchPGStore(t)
	ctx := context.Background()
	tenant := billingBatchPGTenant(t, s)
	baseline, err := s.GetTenantBillingSummary(tenant.ID)
	mustNoErr(t, err)
	var wg sync.WaitGroup
	errors := make(chan error, 20)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := s.TopUpTenantBilling(tenant.ID, 100, fmt.Sprintf("concurrent-%d", i))
			errors <- err
		}(i)
	}
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, err := s.GetTenantBillingSummaries(ctx, []string{tenant.ID})
			errors <- err
		}()
	}
	wg.Wait()
	close(errors)
	for err := range errors {
		mustNoErr(t, err)
	}
	after, _, err := s.GetTenantBillingSummaries(ctx, []string{tenant.ID})
	testkit.Requiref(t, !(err != nil || after[0].BalanceMicroCents != baseline.BalanceMicroCents+800*microCentsPerCent), "lost concurrent credit: %+v %v", after, err)
	ids := []string{tenant.ID}
	for i := 0; i < 105; i++ {
		ids = append(ids, billingBatchPGTenant(t, s).ID)
	}
	start := time.Now()
	result, missing, err := s.GetTenantBillingSummaries(ctx, ids)
	testkit.Requiref(t, !(err != nil || len(result) != len(ids) || len(missing) != 0), "incomplete batch: %d %v %v", len(result), missing, err)
	t.Logf("106-tenant complete billing transaction: %s", time.Since(start))
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, err := s.GetTenantBillingSummaries(cancelled, ids); err == nil {
		t.Fatal("cancelled request succeeded")
	}
}
