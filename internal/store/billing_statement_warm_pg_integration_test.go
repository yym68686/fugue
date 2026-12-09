package store

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"testing"
	"time"

	"fugue/internal/testkit"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

type billingPrepareCapture struct {
	postgresReadTracer
	queries map[string]bool
}

func (capture *billingPrepareCapture) TracePrepareStart(ctx context.Context, conn *pgx.Conn, data pgx.TracePrepareStartData) context.Context {
	if ctx.Value(readStageObserverKey{}) != nil {
		capture.queries[data.SQL] = true
	}
	return capture.postgresReadTracer.TracePrepareStart(ctx, conn, data)
}

func TestPreparedBillingStatementsPreserveResultsWithoutForegroundPreparation(t *testing.T) {
	s := billingBatchPGStore(t)
	// Billing depends on the tables, not on a production Edge migration receipt.
	mustNoErr(t, s.ensureDatabaseReady())
	tenant := billingBatchPGTenant(t, s)
	config, err := pgx.ParseConfig(s.databaseURL)
	mustNoErr(t, err)
	capture := &billingPrepareCapture{queries: map[string]bool{}}
	config.Tracer = capture
	firstDB := stdlib.OpenDB(*config)
	defer firstDB.Close()
	firstStore := &Store{databaseURL: s.databaseURL, db: firstDB}
	ctx := WithReadStageObserver(context.Background(), func(string, time.Duration) {})
	first, err := firstStore.GetTenantBillingSnapshot(ctx, []string{tenant.ID})
	mustNoErr(t, err)
	testkit.Requiref(t, len(capture.queries) >= 3, "expected input, locking and persistence preparations; got %d", len(capture.queries))
	secondDB, err := openPostgresDatabase(s.databaseURL)
	mustNoErr(t, err)
	defer secondDB.Close()
	secondDB.SetMaxOpenConns(1)
	secondStore := &Store{databaseURL: s.databaseURL, db: secondDB}
	var beforeWarm time.Time
	mustNoErr(t, s.db.QueryRow("SELECT last_accrued_at FROM fugue_tenant_billing WHERE tenant_id = $1", tenant.ID).Scan(&beforeWarm))
	mustNoErr(t, secondStore.WarmBillingStatements(context.Background(), 4))
	var lastAccruedAt time.Time
	mustNoErr(t, s.db.QueryRow("SELECT last_accrued_at FROM fugue_tenant_billing WHERE tenant_id = $1", tenant.ID).Scan(&lastAccruedAt))
	testkit.Require(t, lastAccruedAt.Equal(beforeWarm), "preparation executed billing accrual")
	stages := map[string]time.Duration{}
	second, err := secondStore.GetTenantBillingSnapshot(WithReadStageObserver(context.Background(), func(name string, duration time.Duration) { stages[name] += duration }), []string{tenant.ID})
	mustNoErr(t, err)
	for _, name := range []string{"billing_inputs_prepare", "billing_locks_prepare", "billing_persist_prepare"} {
		if _, ok := stages[name]; ok {
			t.Fatalf("foreground still prepared %s", name)
		}
	}
	first.Billings[0].LastAccruedAt = time.Time{}
	first.Billings[0].UpdatedAt = time.Time{}
	second.Billings[0].LastAccruedAt = time.Time{}
	second.Billings[0].UpdatedAt = time.Time{}
	testkit.Require(t, reflect.DeepEqual(first.Billings, second.Billings), "preparation changed billing results")
}

func TestBillingStatementWarmDistinctConnectionsAndReplacement(t *testing.T) {
	s := billingBatchPGStore(t)
	mustNoErr(t, s.ensureDatabaseReady())
	db, err := openPostgresDatabase(s.databaseURL)
	mustNoErr(t, err)
	defer db.Close()
	db.SetMaxIdleConns(3)
	db.SetMaxOpenConns(3)
	warmStore := &Store{db: db}
	for round := 0; round < 2; round++ {
		mustNoErr(t, warmStore.WarmBillingStatements(context.Background(), 3))
		var held []*sql.Conn
		for i := 0; i < 3; i++ {
			conn, err := db.Conn(context.Background())
			mustNoErr(t, err)
			held = append(held, conn)
			var count int
			err = conn.QueryRowContext(context.Background(), "SELECT count(*) FROM pg_prepared_statements WHERE statement = ANY($1::text[])", []string{billingSnapshotInputsSQL, billingSnapshotLocksSQL, billingSnapshotPersistSQL, billingSnapshotEventsSQL}).Scan(&count)
			testkit.Checkf(t, !(err != nil || count != 4), "connection %d: prepared=%d error=%v", i, count, err)
		}
		for _, conn := range held {
			_ = conn.Close()
		}
		// Replace all physical connections, as happens across a DB switch.
		db.SetMaxIdleConns(0)
		db.SetMaxIdleConns(3)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := warmStore.WarmBillingStatements(ctx, 3); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation lost: %v", err)
	}
	if stats := db.Stats(); stats.InUse != 0 {
		t.Fatalf("connections leaked: %+v", stats)
	}
	mustNoErr(t, warmStore.WarmBillingStatements(context.Background(), 0))
	if stats := db.Stats(); stats.OpenConnections != 0 {
		t.Fatalf("disabled warmer opened connections: %+v", stats)
	}
}

func TestBillingStatementWarmCannotWarmSeparateAPIPool(t *testing.T) {
	s := billingBatchPGStore(t)
	mustNoErr(t, s.ensureDatabaseReady())
	openPool := func() *Store {
		t.Helper()
		db, err := openPostgresDatabase(s.databaseURL)
		mustNoErr(t, err)
		t.Cleanup(func() { _ = db.Close() })
		db.SetMaxIdleConns(1)
		db.SetMaxOpenConns(1)
		return &Store{db: db}
	}
	prepared := func(pool *Store, want int) {
		t.Helper()
		var got int
		queries := []string{billingSnapshotInputsSQL, billingSnapshotLocksSQL, billingSnapshotPersistSQL, billingSnapshotEventsSQL}
		err := pool.db.QueryRowContext(t.Context(), "SELECT count(*) FROM pg_prepared_statements WHERE statement = ANY($1::text[])", queries).Scan(&got)
		testkit.Requiref(t, !(err != nil || got != want), "prepared=%d, want %d: %v", got, want, err)
	}
	workerPool, apiPool := openPool(), openPool()
	mustNoErr(t, workerPool.WarmBillingStatements(t.Context(), 1))
	prepared(workerPool, 4)
	prepared(apiPool, 0)
	mustNoErr(t, apiPool.WarmBillingStatements(t.Context(), 1))
	prepared(apiPool, 4)
}
