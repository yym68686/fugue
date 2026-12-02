package observationstorage

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"fugue/internal/bundleauth"
	"fugue/internal/model"
	"fugue/internal/platformsafety"
	"fugue/internal/testpostgres"
)

func TestHeartbeatRetentionPostgresResumesWithSignedBoundary(t *testing.T) {
	ctx := t.Context()
	dsn := testpostgres.Database(t, "")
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
	exec(`CREATE SCHEMA IF NOT EXISTS fugue_observation_maintenance;
CREATE TABLE IF NOT EXISTS fugue_meta(key text PRIMARY KEY,value text NOT NULL,updated_at timestamptz);
CREATE TABLE IF NOT EXISTS fugue_security_audit_chain_state(chain_id text PRIMARY KEY,last_sequence bigint,last_hash text,updated_at timestamptz);
CREATE TABLE IF NOT EXISTS fugue_audit_events(id text PRIMARY KEY,tenant_id text,actor_type text,actor_id text,action text,target_type text,target_id text,
 metadata_json jsonb,chain_id text,chain_sequence bigint,previous_hash text,event_hash text,provenance_json jsonb,created_at timestamptz);
CREATE UNIQUE INDEX ON fugue_audit_events(chain_id,chain_sequence) WHERE chain_id<>'' AND chain_sequence>0`)
	installer, err := os.ReadFile("heartbeat_retention.sql")
	if err != nil {
		t.Fatal(err)
	}
	exec(string(installer))
	keys := bundleauth.NewKeyring("synthetic-key", "test", "", "", nil)
	verify := func(event model.AuditEvent) error { return platformsafety.VerifyTamperEvidentAuditEvent(event, keys) }
	now := time.Now().UTC().Truncate(time.Second)
	for _, target := range []string{"consumer-a", "shadow_consumer-b"} {
		chain, prior := HeartbeatChainPrefix+target, ""
		action, kind := "platform_consumer.heartbeat_accepted", "platform_consumer"
		if target == "shadow_consumer-b" {
			action, kind = "platform_consumer.shadow_observed", "platform_shadow_consumer"
		}
		exec(`INSERT INTO fugue_security_audit_chain_state(chain_id,last_sequence,last_hash,updated_at) VALUES($1,3,'fixture',$2)`, chain, now)
		for i := 1; i <= 3; i++ {
			event, err := platformsafety.SignTamperEvidentAuditEvent(model.AuditEvent{
				ID: fmt.Sprintf("%s-%d", target, i), ActorType: "platform_component", ActorID: "synthetic",
				Action: action, TargetType: kind, TargetID: target,
				ChainID: chain, ChainSequence: int64(i), PreviousHash: prior, CreatedAt: now.Add(-10 * 24 * time.Hour),
			}, keys)
			if err != nil {
				t.Fatal(err)
			}
			prior = event.EventHash
			provenance, _ := json.Marshal(event.Provenance)
			exec(`INSERT INTO fugue_audit_events(id,tenant_id,actor_type,actor_id,action,target_type,target_id,metadata_json,chain_id,chain_sequence,previous_hash,event_hash,provenance_json,created_at)
VALUES($1,NULL,$2,$3,$4,$5,$6,NULL,$7,$8,$9,$10,$11,$12)`,
				event.ID, event.ActorType, event.ActorID, event.Action, event.TargetType, event.TargetID,
				event.ChainID, event.ChainSequence, event.PreviousHash, event.EventHash, provenance, event.CreatedAt)
		}
	}
	exec(`INSERT INTO fugue_audit_events(id,actor_type,actor_id,action,target_type,target_id,created_at)
VALUES('business-audit','user','fixture','app.delete','app','fixture',clock_timestamp()-interval '60 days')`)
	policy := ObservationRetentionPolicy{Enabled: true, BatchRows: 2, HeartbeatDays: 7, HeartbeatRowsPerChain: 1000}
	role := fmt.Sprintf("fugue_heartbeat_fixture_%d", os.Getpid())
	legacyRole := role + "_api"
	exec(`CREATE ROLE ` + role)
	exec(`CREATE ROLE ` + legacyRole)
	defer func() {
		if _, err := admin.ExecContext(ctx, `DROP OWNED BY `+role+`,`+legacyRole+`; DROP ROLE `+role+`,`+legacyRole); err != nil {
			t.Error(err)
		}
	}()
	exec(`GRANT USAGE ON SCHEMA fugue_observation_maintenance TO ` + role + `;
GRANT SELECT ON fugue_observation_maintenance.heartbeat_retention_worker_progress TO ` + role + `;
GRANT EXECUTE ON FUNCTION fugue_observation_maintenance.read_heartbeat_retention_v1(integer),
fugue_observation_maintenance.finish_heartbeat_retention_v1(text,text[],integer,integer,boolean) TO ` + role)
	exec(`GRANT SELECT,DELETE ON public.fugue_audit_events TO ` + legacyRole + `;
GRANT SELECT,INSERT ON public.fugue_meta TO ` + legacyRole)
	open := func() (*Worker, func()) {
		db, err := sql.Open("pgx", dsn+"&role="+role)
		if err != nil {
			t.Fatal(err)
		}
		return &Worker{db: db}, func() { _ = db.Close() }
	}
	check := func(worker *Worker, state string, count int64) {
		t.Helper()
		pass, err := worker.RunHeartbeatRetentionPass(ctx, policy, verify)
		if err != nil || pass.State != state || pass.Deleted != count {
			t.Fatalf("worker pass = %+v, %v, want %s with %d deletions", pass, err, state, count)
		}
	}
	worker, closeWorker := open()
	defer closeWorker()
	for _, query := range []string{
		`SELECT * FROM fugue_audit_events`, `DELETE FROM fugue_audit_events`,
		`UPDATE fugue_meta SET value='worker'`, `SELECT * FROM fugue_security_audit_chain_state`,
		`SELECT fugue_observation_maintenance.next_heartbeat_retention_chain_v1()`,
	} {
		if _, err := worker.db.ExecContext(ctx, query); err == nil {
			t.Fatalf("restricted role could run %s", query)
		}
	}
	check(worker, "standby", 0)
	var triggerEnabled string
	if err = admin.QueryRowContext(ctx, `SELECT tgenabled::text FROM pg_trigger
		WHERE tgrelid='public.fugue_audit_events'::regclass
		  AND tgname='fugue_heartbeat_retention_delete_fence_v1' AND tgtype=11`).Scan(&triggerEnabled); err != nil || triggerEnabled != "A" {
		t.Fatalf("worker retention delete fence is not enabled in every replication mode: %q, %v", triggerEnabled, err)
	}
	activation, err := os.ReadFile("heartbeat_retention_activate.sql")
	if err != nil {
		t.Fatal(err)
	}
	lock, err := admin.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback()
	if _, err = lock.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, HeartbeatRetentionLock); err != nil {
		t.Fatal(err)
	}
	check(worker, "busy", 0)
	var lockError *pgconn.PgError
	if _, err = admin.ExecContext(ctx, string(activation)); !errors.As(err, &lockError) || lockError.Code != "55P03" {
		t.Fatalf("handoff did not honor the legacy advisory lock: %v", err)
	}
	if err = lock.Rollback(); err != nil {
		t.Fatal(err)
	}
	check(worker, "standby", 0)
	exec(string(activation))
	exec(string(activation))
	legacy, err := sql.Open("pgx", dsn+"&role="+legacyRole)
	if err != nil {
		t.Fatal(err)
	}
	defer legacy.Close()
	legacyTx, err := legacy.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer legacyTx.Rollback()
	const staleAnchor = "observation-retention/heartbeat-boundary/platform-consumer-heartbeat:consumer-a"
	if _, err = legacyTx.ExecContext(ctx, `INSERT INTO fugue_meta VALUES($1,'stale',clock_timestamp())`, staleAnchor); err != nil {
		t.Fatal(err)
	}
	if _, err = legacyTx.ExecContext(ctx, `DELETE FROM fugue_audit_events WHERE id='consumer-a-1'`); err == nil {
		t.Fatal("legacy rollback deleted a worker-owned heartbeat event")
	}
	if err = legacyTx.Commit(); err == nil {
		t.Fatal("legacy rollback committed a stale anchor")
	}
	check(worker, "ready", 2)
	closeWorker()
	replacement, closeReplacement := open()
	defer closeReplacement()
	check(replacement, "ready", 2)
	check(replacement, "wrap", 0)
	check(replacement, "ready", 0)
	progress, err := replacement.ReadHeartbeatRetentionProgress(ctx)
	if err != nil || progress.Owner != "worker" || progress.CompletedPasses != 4 || progress.TotalDeleted != 4 || progress.IntegrityFailures != 0 {
		t.Fatalf("unexpected durable progress: %+v, %v", progress, err)
	}
	var retained int
	if err = admin.QueryRowContext(ctx, `SELECT count(*) FROM fugue_audit_events WHERE chain_sequence = 3`).Scan(&retained); err != nil || retained != 2 {
		t.Fatalf("replay heads retained = %d, %v", retained, err)
	}
	var boundaryRaw string
	if err = admin.QueryRowContext(ctx, `SELECT value FROM public.fugue_meta
		WHERE key='observation-retention/heartbeat-boundary/platform-consumer-heartbeat:shadow_consumer-b'`).Scan(&boundaryRaw); err != nil {
		t.Fatal(err)
	}
	var boundary model.AuditEvent
	if err = json.Unmarshal([]byte(boundaryRaw), &boundary); err != nil || boundary.ChainSequence != 2 || verify(boundary) != nil {
		t.Fatalf("worker did not preserve the verifiable shadow boundary: %v", err)
	}
	if err = admin.QueryRowContext(ctx, `SELECT count(*) FROM fugue_audit_events WHERE id='business-audit'`).Scan(&retained); err != nil || retained != 1 {
		t.Fatalf("unrelated audit event retained = %d, %v", retained, err)
	}
}
