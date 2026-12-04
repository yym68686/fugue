package store

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformproducer/offlinerecovery/checkpointpg"
	"fugue/internal/schemamigrate"
	"fugue/internal/testpostgres"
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
	quoted := quotePostgresIntegrationIdentifier(t, role)
	exec("CREATE ROLE " + quoted + " LOGIN NOSUPERUSER NOCREATEROLE NOINHERIT PASSWORD '" + routeHandoffFixturePassword + "'")
	defer func() {
		if _, err := admin.ExecContext(context.Background(), "DROP OWNED BY "+quoted+"; DROP ROLE "+quoted); err != nil {
			t.Error(err)
		}
	}()
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	u.User = url.UserPassword(role, routeHandoffFixturePassword)
	guardian, err := sql.Open("pgx", u.String())
	if err != nil {
		t.Fatal(err)
	}
	defer guardian.Close()
	exec(schemamigrate.PlatformProducerWriterSQL)
	exec(schemamigrate.PlatformRecoveryProjectionSQL)
	exec("GRANT USAGE ON SCHEMA fugue_platform_ownership TO " + quoted)
	exec(`GRANT EXECUTE ON FUNCTION fugue_platform_ownership.read_route_projection_v1(),
		fugue_platform_ownership.read_route_node_v1(text) TO ` + quoted)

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
	exec(`INSERT INTO fugue_platform_ownership.route_projection VALUES
		(true,'active',3,5,'gate',$1,'{}','dns',$2,'{}','static',$3,'{}',$4,$5)`,
		digest("a"), digest("b"), digest("c"), []byte(`{"route_holds":[{"edge_id":"named"}]}`), make([]byte, 64))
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
		`UPDATE fugue_platform_ownership.route_projection SET release_version=4`,
	} {
		if _, err := guardian.ExecContext(ctx, q); err == nil {
			t.Fatalf("Guardian received a base table capability: %s", q)
		}
	}
	exec(`UPDATE fugue_platform_release_lanes SET frozen=true WHERE lane_key=$1`, lane)
	verifyCurrent(false)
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
