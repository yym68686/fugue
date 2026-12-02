package automationshadow

import (
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"fugue/internal/automation"
	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/store/contract"
	"fugue/internal/testpostgres"
)

//go:embed intents.sql
var intentSchema string

//go:embed dispatch.sql
var dispatchSchema string

func TestPostgresShadowIntentsAreFencedObserveOnlyAndReplayable(t *testing.T) {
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
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := admin.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(cursorSchema)
	exec(appObservationSchema)
	exec(intentSchema)
	exec(dispatchSchema)
	now := time.Now().UTC().Truncate(time.Microsecond)
	policy := model.AutomationPolicy{
		ID: "policy", TenantID: "tenant", ProjectID: "project", Kind: model.AutomationPolicyKindAppRecovery,
		OwnerType: model.AutomationOwnerUser, Scope: model.AutomationScope{Type: model.AutomationScopeApp, ID: "app"},
		Mode: model.GatePolicyModeShadow, Generation: 1,
		Rules: []model.AutomationRule{{
			ID: "rule", Trigger: model.AutomationTrigger{Type: model.AutomationTriggerRequestMetric, Source: "app_request_outcomes",
				RequestMetric: &model.AutomationRequestMetricSelector{Metric: "http_status", Window: "2m", StatusCodes: []int{503}},
				InvariantID:   "app.request_unavailability", MinimumSamples: 1, MinimumFailureDomains: 1},
			Action: model.AutomationAction{Type: "restart_app"},
			Safety: model.AutomationSafetyPolicy{TTL: "5m", ActionContractID: "app.restart", GatePolicyID: "automation.app-restart"},
		}},
	}
	rules, err := json.Marshal(policy.Rules)
	if err != nil {
		t.Fatal(err)
	}
	exec("INSERT INTO public.fugue_tenants(id,name,slug,status,created_at,updated_at) VALUES ('tenant','Tenant','tenant','active',now(),now())")
	exec("INSERT INTO public.fugue_projects(id,tenant_id,name,slug,created_at,updated_at) VALUES ('project','tenant','Project','project',now(),now())")
	exec(`INSERT INTO public.fugue_apps(id,tenant_id,project_id,name,spec_json,status_json,created_at,updated_at)
		VALUES ('app','tenant','project','App','{"image":"registry.test/app:v1","replicas":1}','{"phase":"degraded"}',now(),now())`)
	exec(`INSERT INTO public.fugue_automation_policies
		(id,tenant_id,project_id,name,kind,owner_type,scope_type,scope_id,mode,rules_json,generation,created_at,updated_at)
		VALUES ('policy','tenant','project','Policy','app_recovery','user','app','app','shadow',$1::jsonb,1,now(),now())`, rules)
	if err := state.ReconcileAutomationShadowApps(ctx); err != nil {
		t.Fatal(err)
	}
	app, err := state.GetApp("app")
	if err != nil {
		t.Fatal(err)
	}
	view, err := ObserveApp(app)
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("fugue_shadow_intents_%d", os.Getpid())
	role := pgx.Identifier{name}.Sanitize()
	exec("CREATE ROLE " + role)
	defer exec("DROP OWNED BY " + role + "; DROP ROLE " + role)
	worker, err := sql.Open("pgx", dsn+"&role="+name)
	if err != nil {
		t.Fatal(err)
	}
	defer worker.Close()
	exec("GRANT USAGE ON SCHEMA fugue_automation_shadow TO " + role +
		"; GRANT EXECUTE ON FUNCTION fugue_automation_shadow.read_owner_v1(), fugue_automation_shadow.append_audited_intent_v1(jsonb,text), " +
		"fugue_automation_shadow.read_dispatch_input_v1(text), fugue_automation_shadow.append_held_dispatch_v1(jsonb,text) TO " + role)
	evidence := model.AutomationEvaluationEvidence{
		CollectedBy: model.AutomationIntentSourceControlLoop, Trusted: true, WindowStartedAt: now.Add(-2 * time.Minute), WindowEndedAt: now,
		AppRevision: view.Revision, AppReadiness: view.Readiness, AppReadinessObservedAt: view.ReadinessObservedAt,
		RequestOutcomes: []model.AutomationRequestOutcomeAggregate{{StatusCode: 503, Count: 1, FailureDomain: "runtime-a"}},
	}
	candidate := func(evidence model.AutomationEvaluationEvidence) model.AutomationActionIntent {
		t.Helper()
		result, err := automation.EvaluatePolicy(automation.EvaluationInput{Policy: policy, RuleID: "rule", Evidence: evidence, Now: evidence.WindowEndedAt})
		if err != nil {
			t.Fatal(err)
		}
		intent, err := automation.NewObservedActionIntent(policy, result)
		if err != nil {
			t.Fatal(err)
		}
		return intent
	}
	intent := candidate(evidence)
	assertCode := func(err error, want string) {
		t.Helper()
		var pgerr *pgconn.PgError
		if !errors.As(err, &pgerr) || pgerr.Code != want {
			t.Fatalf("error = %v, want PostgreSQL %s", err, want)
		}
	}
	for _, query := range []string{
		"SELECT id FROM public.fugue_automation_action_intents",
		"UPDATE public.fugue_automation_action_intents SET status='observed'",
		"INSERT INTO public.fugue_automation_action_dispatches DEFAULT VALUES",
		"UPDATE public.fugue_automation_action_dispatches SET status='ready'",
		"UPDATE public.fugue_automation_action_fencing SET last_token=99",
		"INSERT INTO public.fugue_audit_events DEFAULT VALUES",
		"SELECT * FROM fugue_automation_shadow.append_intent_v1('{}'::jsonb)",
		"SELECT fugue_automation_shadow.worker_write_allowed_v1()",
	} {
		_, err := worker.ExecContext(ctx, query)
		assertCode(err, "42501")
	}
	raw, err := json.Marshal(intent)
	if err != nil {
		t.Fatal(err)
	}
	_, err = worker.ExecContext(ctx, "SELECT * FROM fugue_automation_shadow.append_audited_intent_v1($1,'app')", raw)
	assertCode(err, "55000")
	exec("INSERT INTO public.fugue_meta(key,value) VALUES ('automation-shadow/owner/v1','worker')")
	_, err = worker.ExecContext(ctx, "SELECT * FROM fugue_automation_shadow.append_audited_intent_v1($1,'app')", raw)
	assertCode(err, "55000") // Ownership alone is not sufficient.
	_, err = worker.ExecContext(ctx, "SELECT fugue_automation_shadow.append_held_dispatch_v1('{}'::jsonb,'app')")
	assertCode(err, "55000")
	scheduler := PostgresScheduler{DB: worker}
	acquired, err := scheduler.WithLeadership(ctx, func(session PostgresShadowSession) error {
		_, err := session.conn.ExecContext(ctx, `SELECT * FROM fugue_automation_shadow.append_audited_intent_v1($1::jsonb || '{"production_mutation_allowed":true}'::jsonb,'app')`, raw)
		assertCode(err, "22023")
		expired := evidence
		expired.WindowStartedAt = expired.WindowStartedAt.Add(-10 * time.Minute)
		expired.WindowEndedAt = expired.WindowEndedAt.Add(-10 * time.Minute)
		if _, _, err := session.AppendIntent(ctx, policy, candidate(expired), "app"); !errors.Is(err, contract.ErrAutomationObservationExpired) {
			t.Fatalf("expired catch-up evidence should let the evaluator continue: %v", err)
		}
		first, created, err := session.AppendIntent(ctx, policy, intent, "app")
		if err != nil || !created || first.ID == "" || first.ProductionMutationAllowed {
			t.Fatalf("append = id:%s created:%t err:%v", first.ID, created, err)
		}
		dispatcher := Dispatcher{
			Store: PostgresDispatches{Session: session, Context: ctx, ObservationLayer: "app"},
			GatePolicies: func() ([]model.GatePolicy, error) {
				return []model.GatePolicy{{ID: "automation.app-restart", Mode: model.GatePolicyModeEnforced, Scope: model.GatePolicyScopeApp}}, nil
			},
		}
		dispatch, created, err := dispatcher.Prepare(first, "app")
		if err != nil || !created || dispatch.Status != model.AutomationActionDispatchStatusHeld || dispatch.SafetyDecision.ProductionMutationAllowed {
			t.Fatalf("dispatch = id:%s created:%t status:%s err:%v", dispatch.ID, created, dispatch.Status, err)
		}
		fromAPI, err := state.GetAutomationActionDispatchByIntent(first.ID)
		if err != nil || fromAPI.ID != dispatch.ID || fromAPI.WALHash != dispatch.WALHash ||
			!fromAPI.CreatedAt.Equal(dispatch.CreatedAt) || fromAPI.FencingToken != 1 {
			t.Fatalf("API could not validate the worker WAL: id:%s token:%d err:%v", fromAPI.ID, fromAPI.FencingToken, err)
		}
		decoded, err := json.Marshal(dispatch)
		if err != nil {
			t.Fatal(err)
		}
		for _, rejected := range []struct{ patch, code string }{
			{`{"status":"ready"}`, "22023"},
			{`{"subject":"another-app"}`, "22023"},
			{`{"fencing_token":99}`, "40001"},
			{`{"fencing_token":2}`, "23505"},
		} {
			_, err := session.conn.ExecContext(ctx, `SELECT fugue_automation_shadow.append_held_dispatch_v1($1::jsonb || $2::jsonb,'app')`, decoded, rejected.patch)
			assertCode(err, rejected.code)
		}
		var token int64
		if err := admin.QueryRowContext(ctx, "SELECT last_token FROM public.fugue_automation_action_fencing").Scan(&token); err != nil || token != 1 {
			t.Fatalf("a rejected duplicate must not change the fencing token: token=%d err=%v", token, err)
		}
		dispatchReplay, dispatchCreated, err := dispatcher.Prepare(first, "app")
		if err != nil || dispatchCreated || dispatchReplay.ID != dispatch.ID {
			t.Fatalf("dispatch replay = id:%s created:%t err:%v", dispatchReplay.ID, dispatchCreated, err)
		}
		replay, created, err := session.AppendIntent(ctx, policy, intent, "app")
		if err != nil || created || replay.ID != first.ID {
			t.Fatalf("replay = id:%s created:%t err:%v", replay.ID, created, err)
		}
		exec(`UPDATE public.fugue_apps SET spec_json=jsonb_set(spec_json,'{image}','"registry.test/app:v2"') WHERE id='app'`)
		evidence.RequestOutcomes[0].Count++
		_, _, err = session.AppendIntent(ctx, policy, candidate(evidence), "app")
		assertCode(err, "40001")
		// A retired input cannot create a new intent, but the already durable
		// intent must still be reusable after a restart.
		replay, created, err = session.AppendIntent(ctx, policy, intent, "app")
		if err != nil || created || replay.ID != first.ID {
			t.Fatalf("replay after app update = id:%s created:%t err:%v", replay.ID, created, err)
		}
		if err := state.ReconcileAutomationShadowApps(ctx); err != nil {
			return err
		}
		app, err := state.GetApp("app")
		if err != nil {
			return err
		}
		current, err := ObserveApp(app)
		if err != nil {
			return err
		}
		evidence.AppRevision = current.Revision
		exec("UPDATE public.fugue_automation_policies SET generation=2 WHERE id='policy'")
		_, _, err = session.AppendIntent(ctx, policy, candidate(evidence), "app")
		assertCode(err, "40001")
		exec("UPDATE public.fugue_meta SET value='api' WHERE key='automation-shadow/owner/v1'")
		_, _, err = session.AppendIntent(ctx, policy, intent, "app")
		assertCode(err, "55000")
		return nil
	})
	if err != nil || !acquired {
		t.Fatalf("worker did not complete fenced verification: acquired=%t err=%v", acquired, err)
	}
	var auditCount int
	if err := admin.QueryRowContext(ctx, `
SELECT count(*) FROM public.fugue_audit_events AS a
JOIN public.fugue_automation_action_intents AS i ON i.id = a.metadata_json->>'intent_id'
WHERE a.actor_type = 'system' AND a.actor_id = 'automation-shadow-control-loop'
  AND a.action = 'automation.policy.evaluate_control_loop' AND a.target_id = i.policy_id
  AND a.tenant_id = i.tenant_id AND a.metadata_json->>'observation_layer' = 'app'
  AND a.metadata_json->>'production_mutation_allowed' = 'false'`).Scan(&auditCount); err != nil || auditCount != 1 {
		t.Fatalf("worker should append one matching audit event for the new intent: count=%d err=%v", auditCount, err)
	}
	if err := admin.QueryRowContext(ctx, `
SELECT count(*) FROM public.fugue_audit_events AS a
JOIN public.fugue_automation_action_dispatches AS d ON d.id = a.target_id
WHERE a.actor_type = 'system' AND a.actor_id = 'automation-shadow-control-loop'
  AND a.action = 'automation.action_dispatch.prepare' AND a.metadata_json->>'wal_hash' = d.wal_hash
  AND a.metadata_json->>'status' = 'held' AND a.metadata_json->>'production_mutation_allowed' = 'false'`).Scan(&auditCount); err != nil || auditCount != 1 {
		t.Fatalf("worker should append one matching audit event for the held dispatch: count=%d err=%v", auditCount, err)
	}
	intents, err := state.ListAutomationActionIntents(store.AutomationActionIntentFilter{TenantID: "tenant"})
	if err != nil || len(intents) != 1 || intents[0].IdempotencyKey != intent.IdempotencyKey {
		t.Fatalf("existing Store read did not recover one compatible intent: count=%d err=%v", len(intents), err)
	}
}
