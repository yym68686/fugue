package automationshadow

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"fugue/internal/model"
	observationcontract "fugue/internal/qualityrollup/contract"
	"fugue/internal/testkit"
	"fugue/internal/testpostgres"
)

//go:embed cursor.sql
var cursorSchema string

//go:embed progress.sql
var progressSchema string

func TestPostgresShadowCursorRestrictedAndFenced(t *testing.T) {
	ctx := t.Context()
	dsn := testpostgres.Database(t, "")
	admin, err := sql.Open("pgx", dsn)
	testkit.NoErr(t, err)
	defer admin.Close()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := admin.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec("CREATE TABLE IF NOT EXISTS public.fugue_meta (key text PRIMARY KEY, value text NOT NULL, updated_at timestamptz NOT NULL DEFAULT now())")
	exec(cursorSchema)
	exec(progressSchema)
	exec("DELETE FROM public.fugue_meta WHERE key IN ($1, $2)", "automation-shadow/owner/v1",
		observationcontract.ObservationCheckpointKey("automation-shadow-cursor/v1"))
	role := pgx.Identifier{fmt.Sprintf("fugue_shadow_cursor_%d", os.Getpid())}.Sanitize()
	exec("CREATE ROLE " + role)
	defer func() {
		exec("DROP OWNED BY " + role + "; DROP ROLE " + role)
	}()
	db, err := sql.Open("pgx", dsn+"&role="+role[1:len(role)-1])
	testkit.NoErr(t, err)
	defer db.Close()
	worker := PostgresCursor{DB: db}
	if _, err := worker.ReadAutomationShadowCursor(ctx); err == nil {
		t.Fatal("unprovisioned worker can read cursor")
	}
	exec("GRANT USAGE ON SCHEMA fugue_automation_shadow TO " + role +
		"; GRANT EXECUTE ON FUNCTION fugue_automation_shadow.read_owner_v1(), fugue_automation_shadow.read_cursor_v1(), " +
		"fugue_automation_shadow.compare_and_swap_cursor_v1(text,text), fugue_automation_shadow.read_progress_v1(), " +
		"fugue_automation_shadow.record_pass_v1(boolean) TO " + role)
	for _, query := range []string{
		"SELECT value FROM public.fugue_meta",
		"UPDATE public.fugue_meta SET value='worker' WHERE key='automation-shadow/owner/v1'",
		"INSERT INTO public.fugue_meta(key,value) VALUES ('other-cursor','{}')",
		"CREATE TABLE fugue_automation_shadow.unapproved (id int)",
	} {
		if _, err := db.ExecContext(ctx, query); err == nil {
			t.Fatalf("worker could execute %s", query)
		}
	}
	scheduler := PostgresScheduler{DB: db}
	assertSwap := func(writer Checkpoints, previous, next []byte, want bool) {
		t.Helper()
		got, err := writer.CompareAndSwapAutomationShadowCursor(ctx, previous, next)
		testkit.Requiref(t, !(err != nil || got != want), "cursor compare-and-swap = %t, %v; want %t", got, err, want)
	}
	first, second := []byte(`{"first":"2026-01-02T03:04:05Z"}`), []byte(`{"second":"2026-01-02T03:04:05Z"}`)
	assertSwap(worker, nil, first, false)
	if owned, err := scheduler.OwnsWriter(ctx); err != nil || owned {
		t.Fatalf("standby worker owns the scheduler: %t, %v", owned, err)
	}
	if raw, err := worker.ReadAutomationShadowCursor(ctx); err != nil || raw != nil {
		t.Fatalf("absent cursor = %s, %v", raw, err)
	}
	exec("INSERT INTO public.fugue_meta(key,value) VALUES ($1,$2)",
		observationcontract.ObservationCheckpointKey("automation-shadow-cursor/v1"), string(first))
	exec("INSERT INTO public.fugue_meta(key,value) VALUES ('automation-shadow/owner/v1','worker')")
	if owned, err := scheduler.OwnsWriter(ctx); err != nil || !owned {
		t.Fatalf("active worker could not read ownership: %t, %v", owned, err)
	}
	if read, err := worker.ReadAutomationShadowCursor(ctx); err != nil || string(read) != string(first) {
		t.Fatalf("worker did not inherit the exact API cursor: %s, %v", read, err)
	}
	var old PostgresShadowSession
	acquired, err := scheduler.WithLeadership(ctx, func(current PostgresShadowSession) error {
		old = current
		contended, err := scheduler.WithLeadership(ctx, func(PostgresShadowSession) error {
			t.Error("second PostgreSQL session ran under an active scheduler")
			return nil
		})
		testkit.Requiref(t, !(err != nil || contended), "second scheduler acquired = %t, %v", contended, err)
		assertSwap(worker, first, second, false)
		lock, err := admin.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer lock.Rollback()
		if _, err := lock.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtextextended('automation-shadow/owner/v1', 0))"); err != nil {
			return err
		}
		assertSwap(current, first, second, false)
		if err := lock.Rollback(); err != nil {
			return err
		}
		assertSwap(current, nil, second, false)
		assertSwap(current, first, second, true)
		assertSwap(current, first, first, false)
		return nil
	})
	testkit.Requiref(t, !(err != nil || !acquired), "active worker failed to acquire and commit: %t, %v", acquired, err)
	if _, err := old.CompareAndSwapAutomationShadowCursor(ctx, second, first); !errors.Is(err, sql.ErrConnDone) {
		t.Fatalf("expired worker still accessed the write session: %v", err)
	}
	acquired, err = scheduler.WithLeadership(ctx, func(replacement PostgresShadowSession) error {
		if read, err := replacement.ReadAutomationShadowCursor(ctx); err != nil || string(read) != string(second) {
			t.Fatalf("replacement did not recover committed cursor: %s, %v", read, err)
		}
		assertSwap(replacement, second, first, true)
		return nil
	})
	testkit.Requiref(t, !(err != nil || !acquired), "replacement worker failed to acquire: %t, %v", acquired, err)
	if read, err := worker.ReadAutomationShadowCursor(ctx); err != nil || string(read) != string(first) {
		t.Fatalf("cursor did not retain the newly committed state: %s, %v", read, err)
	}

	runCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	f := &runnerFixture{policy: model.AutomationPolicy{
		ID: "policy", TenantID: "tenant", Scope: model.AutomationScope{Type: "app", ID: "app"},
		Mode: model.GatePolicyModeShadow, Generation: 1,
		Rules: []model.AutomationRule{{ID: "rule", Trigger: model.AutomationTrigger{
			Type: model.AutomationTriggerRequestMetric, Source: "app_request_outcomes",
			RequestMetric: &model.AutomationRequestMetricSelector{Metric: "http_status", Window: "15m"},
		}}},
	}}
	ran := false
	Runner{
		RecordLeadershipError: func(err error) { t.Error(err); cancel() },
		RecordRun: func(_ time.Time, _ time.Duration, summary RunSummary, err error) {
			ran = true
			testkit.Checkf(t, !(err != nil || summary.IneligiblePolicies != 1), "dedicated worker did not commit on the elected session: summary=%+v err=%v", summary, err)
			cancel()
		},
	}.RunWorker(runCtx, scheduler, func(PostgresShadowSession) Evaluator {
		return Evaluator{Policies: f, ReadApp: f.readApp, PersistIntent: f.persistIntent}
	})
	if read, err := worker.ReadAutomationShadowCursor(ctx); !ran || err != nil || string(read) == string(first) {
		t.Fatalf("runner did not advance the persistent cursor: ran=%t cursor=%s err=%v", ran, read, err)
	}
	if progress, err := scheduler.ReadProgress(ctx); err != nil || progress.Completed != 1 || progress.Failed != 0 || progress.LastSuccessful.IsZero() {
		t.Fatalf("worker did not record its completed pass: %+v, %v", progress, err)
	}
	if err := old.recordPass(ctx, true); err == nil {
		t.Fatal("previous session recorded a pass after losing its leadership")
	}
	exec("UPDATE public.fugue_meta SET value = 'api' WHERE key = 'automation-shadow/owner/v1'")
	acquired, err = scheduler.WithLeadership(ctx, func(PostgresShadowSession) error {
		t.Error("worker ran after ownership rolled back")
		return nil
	})
	testkit.Requiref(t, !(!acquired || err != nil), "rollback standby did not check ownership: acquired=%t, %v", acquired, err)
}
