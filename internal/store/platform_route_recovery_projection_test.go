package store

import (
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/json"
	"errors"
	"net/url"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformproducer"
	"fugue/internal/platformproducer/offlinerecovery"
	"fugue/internal/platformproducer/offlinerecovery/checkpointpg"
	"fugue/internal/schemamigrate"
	"fugue/internal/testpostgres"

	"github.com/jackc/pgx/v5"
)

func TestPlatformRouteRecoveryProjectionExposesOnlyActiveInputs(t *testing.T) {
	dsn := testpostgres.Database(t, "")
	admin, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := admin.ExecContext(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	role := model.NewID("route_projection")
	quoted := pgx.Identifier{role}.Sanitize()
	const password = "disposable-route-projection-test"
	exec("CREATE ROLE " + quoted + " LOGIN NOSUPERUSER NOCREATEROLE NOINHERIT PASSWORD '" + password + "'")
	defer func() {
		if _, err := admin.ExecContext(context.Background(), "DROP OWNED BY "+quoted+"; DROP ROLE "+quoted); err != nil {
			t.Error(err)
		}
	}()
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	u.User = url.UserPassword(role, password)
	guardian, err := sql.Open("pgx", u.String())
	if err != nil {
		t.Fatal(err)
	}
	defer guardian.Close()
	// The disposable template may already include the normal migration.
	// Rehearse a first install in this test's private clone.
	exec("DROP SCHEMA IF EXISTS fugue_platform_ownership CASCADE")
	exec("ALTER DEFAULT PRIVILEGES GRANT EXECUTE ON FUNCTIONS TO " + quoted)
	if err := schemamigrate.MigratePlatformRecoveryStandby(ctx, dsn); err == nil || !strings.Contains(err.Error(), "default database privileges") {
		t.Fatalf("installer accepted implicit runtime grants: %v", err)
	}
	exec("ALTER DEFAULT PRIVILEGES REVOKE EXECUTE ON FUNCTIONS FROM " + quoted)
	for range 2 {
		if err := schemamigrate.MigratePlatformRecoveryStandby(ctx, dsn); err != nil {
			t.Fatal(err)
		}
	}
	var standby bool
	if err := admin.QueryRowContext(ctx, `SELECT
		NOT EXISTS (SELECT FROM fugue_platform_ownership.writer)
		AND NOT EXISTS (SELECT FROM fugue_platform_ownership.recovery_checkpoint)
		AND NOT EXISTS (SELECT FROM fugue_platform_ownership.route_projection)
		AND NOT EXISTS (SELECT FROM pg_trigger WHERE tgrelid='public.fugue_meta'::regclass
		    AND tgname='fugue_route_checkpoint_v1')`).Scan(&standby); err != nil || !standby {
		t.Fatalf("standby install enabled runtime behavior: %v", err)
	}
	if _, err := guardian.ExecContext(ctx, "SELECT fugue_platform_ownership.read_route_projection_v1()"); err == nil {
		t.Fatal("standby installation granted read access")
	}
	exec("GRANT USAGE ON SCHEMA fugue_platform_ownership TO " + quoted)
	exec(`GRANT EXECUTE ON FUNCTION fugue_platform_ownership.read_route_projection_v1(),
		fugue_platform_ownership.read_route_node_v1(text), fugue_platform_ownership.preview_route_last_attempt_v1(text) TO ` + quoted)

	const lane = "policy_snapshot|platform-config-producer|shadow"
	digest := func(s string) string { return "sha256:" + strings.Repeat(s, 64) }
	exec(`INSERT INTO fugue_platform_artifacts (id,artifact_kind,scope_key,generation,status,content_hash,created_at,updated_at)
		VALUES ('gate','policy_snapshot','platform-config-producer','one','validated',$1,now(),now()),
		('dns','policy_snapshot','global','one','validated',$2,now(),now()),
		('static','platform_intent','global','one','validated',$3,now(),now())`, digest("a"), digest("b"), digest("c"))
	exec(`INSERT INTO fugue_platform_artifact_releases
		(id,artifact_id,artifact_kind,scope_key,generation,release_channel,status,released_at,created_at,updated_at,lane_key,version,fencing_token)
		VALUES ('active','gate','policy_snapshot','platform-config-producer','one','shadow','active',now(),now(),now(),$1,3,5)`, lane)
	exec(`INSERT INTO fugue_platform_release_lanes(lane_key,artifact_kind,scope_key,release_channel,fencing_token,version,active_release_id,updated_at)
		VALUES ($1,'policy_snapshot','platform-config-producer','shadow',5,3,'active',now())`, lane)
	exec(`INSERT INTO fugue_edge_groups(id,created_at,updated_at) VALUES('edge-group-a',now(),now())`)
	exec(`INSERT INTO fugue_edge_nodes(id,edge_group_id,public_ipv4,status,healthy,caddy_last_error,token_hash,last_heartbeat_at,created_at,updated_at)
		VALUES ('named','edge-group-a','192.0.2.1','degraded',true,'private error','private hash',now(),now(),now()),
		('foreign','edge-group-a','192.0.2.2','healthy',true,'','another private hash',now(),now(),now())`)
	hold := platformproducer.OfflineEdge{EdgeID: "named", EdgeGroupID: "edge-group-a", PublicIPv4: "8.8.8.8", Reason: "maintenance",
		Recovery: &platformproducer.OfflineEdgeRecoveryPolicy{Hostname: "recovery.example.test", Path: "/",
			ProbeIntervalSeconds: 300, ProbeTimeoutSeconds: 5, SuccessThreshold: 3, FailureThreshold: 1, FreshnessSeconds: 1800}}
	at := time.Date(2030, 1, 2, 3, 9, 5, 0, time.UTC)
	namedKey := platformproducer.OfflineRecoveryDigest(hold)
	foreignKey := digest("e")
	const schema = "fugue.route-recovery-projection/v1"
	binding := offlinerecovery.ReleaseBinding{ReleaseID: "active", ReleaseVersion: 3, ReleaseFence: 5, PolicyID: "gate",
		PolicyDigest: digest("a"), DNSPolicyDigest: digest("b"), StaticIntentDigest: digest("c")}
	body, err := json.Marshal(offlinerecovery.RouteProjection{Schema: schema, Binding: binding, IssuedAt: at.Add(-time.Minute),
		RouteHolds: []platformproducer.OfflineEdge{hold}, RouteKeys: []string{namedKey}})
	if err != nil {
		t.Fatal(err)
	}
	public, private, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	signature := ed25519.Sign(private, append([]byte(schema+"\x00"), body...))
	exec(`INSERT INTO fugue_platform_ownership.route_projection VALUES
		(true,'active',3,5,'gate',$1,'{}','dns',$2,'{}','static',$3,'{}',$4,$5)`,
		digest("a"), digest("b"), digest("c"), body, signature)
	preview := func(key string) (time.Time, error) {
		t.Helper()
		tx, err := guardian.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		return checkpointpg.PreviewLastAttempt(ctx, tx, "edge-offline-recovery/"+key)
	}
	if got, err := preview(namedKey); !got.IsZero() || err != nil {
		t.Fatalf("missing checkpoint must remain distinct from a denied read: %v, %v", got, err)
	}
	const storageKey = `'observation/v1/' || encode(sha256(convert_to('edge-offline-recovery/' || $1,'UTF8')),'hex')`
	exec(`INSERT INTO public.fugue_meta(key,value) VALUES (`+storageKey+`,$2)`, namedKey, `{"last_attempt":"2030-01-02T03:04:05Z","unused":"private"}`)
	exec(`INSERT INTO public.fugue_meta(key,value) VALUES (`+storageKey+`,$2)`, foreignKey, `{"last_attempt":"2030-01-02T03:04:05Z"}`)
	if got, err := preview(namedKey); got.Format(time.RFC3339) != "2030-01-02T03:04:05Z" || err != nil {
		t.Fatalf("legacy checkpoint timestamp = %v, %v", got, err)
	}
	func() {
		tx, err := guardian.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		projection, err := checkpointpg.ReadProjection(ctx, tx, public, at)
		if err != nil || projection.Binding != binding {
			t.Fatalf("signed release was not verified: %v", err)
		}
		const replace = `UPDATE public.fugue_meta SET value=$2 WHERE key=` + storageKey
		exec(replace, namedKey, `{"last_attempt":"2030-01-02T03:09:04Z"}`)
		schedule, err := offlinerecovery.PreviewVerifiedRoutes(ctx, at, projection.RouteHolds, func(ctx context.Context, key string) (time.Time, error) {
			return checkpointpg.PreviewLastAttempt(ctx, tx, key)
		})
		if err != nil || schedule.Declarations != 1 || schedule.Due != 1 {
			t.Fatalf("preview did not retain the original snapshot: %+v, %v", schedule, err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		if got, err := preview(namedKey); err != nil || got.Format(time.RFC3339) != "2030-01-02T03:09:04Z" {
			t.Fatalf("new snapshot did not see the concurrent attempt: %v, %v", got, err)
		}
	}()
	if _, err := preview(foreignKey); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("unreferenced checkpoint was readable: %v", err)
	}
	if _, err := checkpointpg.PreviewLastAttempt(ctx, guardian, "edge-offline-recovery/"+namedKey); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("checkpoint was readable without a read-only repeatable-read snapshot: %v", err)
	}
	for _, invalid := range []string{`invalid private json`, `{"last_attempt":"private"}`} {
		exec(`UPDATE public.fugue_meta SET value=$2 WHERE key=`+storageKey, namedKey, invalid)
		if _, err := preview(namedKey); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("invalid checkpoint leaked data or looked absent: %v", err)
		}
	}
	exec(`INSERT INTO fugue_platform_ownership.recovery_checkpoint (declaration, legacy_key, payload, revision)
		VALUES ($1,`+storageKey+`,$2,1)`, namedKey, `{"last_attempt":"2030-01-02T04:04:05Z"}`)
	if got, err := preview(namedKey); got.Format(time.RFC3339) != "2030-01-02T04:04:05Z" || err != nil {
		t.Fatalf("moved checkpoint timestamp = %v, %v", got, err)
	}
	const read = `SELECT release_id FROM fugue_platform_ownership.read_route_projection_v1()`
	verifyCurrent := func(active bool) {
		t.Helper()
		var id string
		err := guardian.QueryRowContext(ctx, read).Scan(&id)
		if active && (err != nil || id != "active") || !active && !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("active=%t projection release=%q, err=%v", active, id, err)
		}
	}
	verifyCurrent(true)
	if n, err := checkpointpg.ReadNode(ctx, guardian, "named"); err != nil || n.ID != "named" || n.TokenHash != "" || n.CaddyLastError != "error" || n.LastHeartbeatAt == nil {
		t.Fatalf("narrow read delivered wrong fields: %+v, %v", n, err)
	}
	if _, err := checkpointpg.ReadNode(ctx, guardian, "foreign"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("unprojected node was readable: %v", err)
	}
	for _, q := range []string{
		`SELECT token_hash FROM public.fugue_edge_nodes`,
		`SELECT content_json FROM public.fugue_platform_artifacts`,
		`SELECT value FROM public.fugue_meta`,
		`SELECT fugue_platform_ownership.read_route_checkpoint_v1('sha256:')`,
		`UPDATE fugue_platform_ownership.route_projection SET release_version=4`,
	} {
		if _, err := guardian.ExecContext(ctx, q); err == nil {
			t.Fatalf("Guardian received a base table capability: %s", q)
		}
	}
	exec(`UPDATE fugue_platform_release_lanes SET frozen=true WHERE lane_key=$1`, lane)
	verifyCurrent(false)
	if _, err := preview(namedKey); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("frozen projection still authorized checkpoint reads: %v", err)
	}
	exec(`UPDATE fugue_platform_release_lanes SET frozen=false WHERE lane_key=$1`, lane)
	verifyCurrent(true)
	exec(`UPDATE fugue_platform_artifacts SET provenance_json='{"changed":true}' WHERE id='dns'`)
	verifyCurrent(false)
	exec(`UPDATE fugue_platform_artifacts SET provenance_json='{}' WHERE id='dns'`)
	verifyCurrent(true)
	exec(`UPDATE fugue_platform_artifact_releases SET version=4 WHERE id='active'`)
	verifyCurrent(false)
	if _, err := checkpointpg.ReadNode(ctx, guardian, "named"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("superseded input still authorized node reads: %v", err)
	}
}
