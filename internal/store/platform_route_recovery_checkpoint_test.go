package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/url"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformproducer/offlinerecovery/checkpointpg"
	"fugue/internal/platformproducer/writerfence"
	"fugue/internal/schemamigrate"
	"fugue/internal/testpostgres"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestPlatformRouteRecoveryCheckpointBlocksLegacyWritesAndResumes(t *testing.T) {
	address := testpostgres.Database(t, "")
	admin, err := sql.Open("pgx", address)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	exec := func(db *sql.DB, q string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	sqlState := func(err error, code string) {
		t.Helper()
		var pg *pgconn.PgError
		if !errors.As(err, &pg) || pg.Code != code {
			t.Fatalf("wanted SQLSTATE %s, got %v", code, err)
		}
	}
	connect := func(name string) *sql.DB {
		t.Helper()
		u, err := url.Parse(address)
		if err != nil {
			t.Fatal(err)
		}
		u.User = url.UserPassword(name, routeHandoffFixturePassword)
		db, err := sql.Open("pgx", u.String())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		return db
	}
	apiName, guardianName := model.NewID("route_api"), model.NewID("route_guardian")
	for _, name := range []string{apiName, guardianName} {
		role := quotePostgresIntegrationIdentifier(t, name)
		exec(admin, "CREATE ROLE "+role+" LOGIN NOSUPERUSER NOCREATEROLE NOINHERIT PASSWORD '"+routeHandoffFixturePassword+"'")
		t.Cleanup(func() {
			if _, err := admin.ExecContext(context.Background(), "DROP OWNED BY "+role+"; DROP ROLE "+role); err != nil {
				t.Error(err)
			}
		})
	}
	apiRole := quotePostgresIntegrationIdentifier(t, apiName)
	guardianRole := quotePostgresIntegrationIdentifier(t, guardianName)
	if err := schemamigrate.MigratePlatformRecoveryStandby(ctx, address); err != nil {
		t.Fatal(err)
	}
	exec(admin, `CREATE TRIGGER fugue_route_checkpoint_v1
		BEFORE INSERT OR UPDATE OR DELETE ON public.fugue_meta
		FOR EACH ROW EXECUTE FUNCTION fugue_platform_ownership.guard_route_checkpoint_v1();
		ALTER TABLE public.fugue_meta ENABLE ALWAYS TRIGGER fugue_route_checkpoint_v1;`)
	exec(admin, `INSERT INTO fugue_platform_ownership.writer VALUES ('offline-recovery','api',1,$1,$2)`, apiName, guardianName)
	exec(admin, "GRANT USAGE ON SCHEMA fugue_platform_ownership TO "+apiRole+","+guardianRole)
	exec(admin, `GRANT EXECUTE ON FUNCTION fugue_platform_ownership.admit_v1(text,bigint),
		fugue_platform_ownership.read_route_checkpoint_v1(text),
		fugue_platform_ownership.put_route_checkpoint_v1(text,bigint,bigint,text) TO `+apiRole+","+guardianRole)
	exec(admin, "GRANT SELECT,INSERT,UPDATE,DELETE ON public.fugue_meta TO "+apiRole)
	apiDB, guardian := connect(apiName), connect(guardianName)
	api := &Store{db: apiDB, dbReady: true}
	api.ConfigurePlatformProducerWriterFence(true)
	if err := api.ConfigurePlatformRouteRecoveryCheckpoint(); err != nil {
		t.Fatal(err)
	}
	route := "sha256:" + strings.Repeat("a", 64)
	capacity := "sha256:" + strings.Repeat("b", 64)
	empty := "sha256:" + strings.Repeat("c", 64)
	routeKey := "edge-offline-recovery/" + route
	capacityKey := "edge-offline-recovery/" + capacity
	rawKey := observationCheckpointKey(routeKey)
	const legacyWrite = `INSERT INTO public.fugue_meta(key,value) VALUES ($1,$2) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value`
	const arm = `SELECT fugue_platform_ownership.arm_route_checkpoints_v1($1)`
	const activeClaim = `{"last_attempt":"2026-12-04T08:00:00Z"}`
	exec(apiDB, legacyWrite, rawKey, activeClaim)
	exec(apiDB, legacyWrite, observationCheckpointKey(capacityKey), `{"capacity":{}}`)
	_, err = guardian.ExecContext(ctx, `SELECT key FROM public.fugue_meta`)
	sqlState(err, "42501")
	_, err = apiDB.ExecContext(ctx, arm, []string{route})
	sqlState(err, "42501")
	_, err = admin.ExecContext(ctx, arm, []string{route, capacity})
	sqlState(err, "55000")
	snapshot, err := checkpointpg.Read(ctx, guardian, route)
	if err != nil || snapshot.Armed {
		t.Fatalf("failed arming partially published a route: %+v, %v", snapshot, err)
	}
	inFlight, err := apiDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer inFlight.Rollback()
	if _, err := inFlight.ExecContext(ctx, legacyWrite, rawKey, activeClaim); err != nil {
		t.Fatal(err)
	}
	_, err = admin.ExecContext(ctx, arm, []string{route})
	sqlState(err, "55P03")
	if err := inFlight.Commit(); err != nil {
		t.Fatal(err)
	}
	stale, err := apiDB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	defer stale.Rollback()
	var value string
	if err := stale.QueryRowContext(ctx, `SELECT value FROM public.fugue_meta WHERE key=$1`, rawKey).Scan(&value); err != nil || value != activeClaim {
		t.Fatalf("legacy claim %q: %v", value, err)
	}
	exec(admin, arm, []string{route, empty})
	exec(admin, arm, []string{route}) // idempotent; never reimports the tombstone
	for _, q := range []string{
		`UPDATE public.fugue_meta SET value='old completion' WHERE key=$1`,
		`DELETE FROM public.fugue_meta WHERE key=$1`,
		`UPDATE public.fugue_meta SET key='other' WHERE key=$1`,
	} {
		_, err := apiDB.ExecContext(ctx, q, rawKey)
		sqlState(err, "42501")
	}
	_, err = stale.ExecContext(ctx, legacyWrite, rawKey, "{}")
	sqlState(err, "40001")
	exec(apiDB, legacyWrite, observationCheckpointKey(capacityKey), `{"capacity":{"report":"still writable"}}`)
	if raw, err := api.ReadObservationCheckpoint(ctx, routeKey); err != nil || string(raw) != activeClaim {
		t.Fatalf("migrated claim = %s, %v", raw, err)
	}
	if raw, err := api.ReadObservationCheckpoint(ctx, "edge-offline-recovery/"+empty); err != nil || len(raw) != 0 {
		t.Fatalf("empty registered checkpoint fell back to tombstone: %s, %v", raw, err)
	}
	update := func(bound context.Context) (bool, error) {
		return api.UpdateObservationCheckpoint(bound, routeKey, func(previous []byte) ([]byte, error) {
			if string(previous) != activeClaim {
				t.Fatalf("old claim lost: %s", previous)
			}
			return []byte(`{"last_result":"pending"}`), nil
		})
	}
	if ok, err := update(ctx); ok || !errors.Is(err, writerfence.ErrNotAdmitted) {
		t.Fatalf("unbound API write = %t, %v", ok, err)
	}
	if held, err := api.WithPlatformOfflineRecovery(ctx, func(bound context.Context, _ func() error) error {
		if ok, err := update(bound); !ok || err != nil {
			t.Fatalf("elected API could not persist pending claim: %t, %v", ok, err)
		}
		return nil
	}); !held || err != nil {
		t.Fatalf("API election = %t, %v", held, err)
	}
	transfer := func(from, to string, epoch int64, receipt string) {
		t.Helper()
		var next int64
		err := admin.QueryRowContext(ctx, `SELECT fugue_platform_ownership.transfer_v1('offline-recovery',$1,$2,$3,$4)`,
			epoch, from, to, "sha256:"+strings.Repeat(receipt, 64)).Scan(&next)
		if err != nil || next != epoch+1 {
			t.Fatalf("transfer %d: %d, %v", epoch, next, err)
		}
	}
	const put = `SELECT fugue_platform_ownership.put_route_checkpoint_v1($1,$2,$3,$4)`
	standby := checkpointpg.Guardian{DB: guardian}
	if held, err := standby.Elect(ctx, func(context.Context, func() error) error {
		t.Fatal("standby Guardian acquired the recovery lane")
		return nil
	}); held || err != nil {
		t.Fatalf("standby Guardian election = %t, %v", held, err)
	}
	_, err = guardian.ExecContext(ctx, put, route, 1, 2, "{}")
	sqlState(err, "42501")
	transfer("api", "guardian", 1, "a")
	_, err = apiDB.ExecContext(ctx, put, route, 1, 2, "{}")
	sqlState(err, "42501")
	// A different connection has only the narrow function grants and resumes
	// the claim left by the API. Duplicate completion uses the same revision.
	replacement := connect(guardianName)
	replacement.SetMaxOpenConns(1)
	restarted := checkpointpg.Guardian{DB: replacement}
	var oldGuardianContext context.Context
	if held, err := restarted.Elect(ctx, func(bound context.Context, check func() error) error {
		oldGuardianContext = context.WithoutCancel(bound)
		if held, err := standby.Elect(ctx, func(context.Context, func() error) error {
			t.Fatal("two Guardian instances entered the recovery lane")
			return nil
		}); held || err != nil {
			t.Fatalf("other Guardian election = %t, %v", held, err)
		}
		if err := check(); err != nil {
			return err
		}
		if payload, err := restarted.ReadObservationCheckpoint(bound, routeKey); err != nil || string(payload) != `{"last_result":"pending"}` {
			t.Fatalf("elected single-connection reader could not see pending work: %q, %v", payload, err)
		}
		if ok, err := restarted.UpdateObservationCheckpoint(bound, routeKey, func(payload []byte) ([]byte, error) {
			if string(payload) != `{"last_result":"pending"}` {
				t.Fatalf("replacement did not find the durable claim: %s", payload)
			}
			return []byte(`{"last_result":"verified"}`), nil
		}); !ok || err != nil {
			t.Fatalf("replacement did not complete the durable claim: %t, %v", ok, err)
		}
		return nil
	}); !held || err != nil {
		t.Fatalf("replacement Guardian election = %t, %v", held, err)
	}
	if ok, err := restarted.UpdateObservationCheckpoint(oldGuardianContext, routeKey, func([]byte) ([]byte, error) {
		t.Fatal("stale Guardian context ran after giving up its connection")
		return nil, nil
	}); ok || !errors.Is(err, writerfence.ErrNotAdmitted) {
		t.Fatalf("stale Guardian context = %t, %v", ok, err)
	}
	var wrote bool
	if err := replacement.QueryRowContext(ctx, put, route, 2, 2, "{}").Scan(&wrote); err != nil || wrote {
		t.Fatalf("duplicate completion = %t, %v", wrote, err)
	}
	transfer("guardian", "api", 2, "b")
	_, err = apiDB.ExecContext(ctx, put, route, 1, 3, "{}")
	sqlState(err, "42501")
	_, err = replacement.ExecContext(ctx, put, route, 2, 3, "{}")
	sqlState(err, "42501")
	_, err = apiDB.ExecContext(ctx, legacyWrite, rawKey, "{}")
	sqlState(err, "42501")
	exec(apiDB, put, route, 3, 3, `{"last_result":"reversed"}`)

	// The hosted selector loads recovery evidence in the same snapshot as
	// physical inventory and retirement; it must not read the tombstone.
	now := time.Now().UTC()
	hold := platformproducer.OfflineEdge{
		EdgeID: "edge-a", EdgeGroupID: "edge-group-a", PublicIPv4: "192.0.2.1", Reason: "maintenance",
		Recovery: &platformproducer.OfflineEdgeRecoveryPolicy{
			Hostname: "recovery.example.test", Path: "/", ProbeIntervalSeconds: 300, ProbeTimeoutSeconds: 5,
			SuccessThreshold: 3, FailureThreshold: 1, FreshnessSeconds: 1800,
		},
	}
	digest := platformproducer.OfflineRecoveryDigest(hold)
	body, err := json.Marshal(platformproducer.OfflineRecoveryObservation{
		EdgeID: hold.EdgeID, DeclarationDigest: digest, LastSuccess: now, LastAttempt: now,
		ProofValidUntil: now.Add(time.Hour), Successes: 3, Admitted: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	exec(apiDB, legacyWrite, observationCheckpointKey(platformproducer.OfflineRecoveryKey(hold)), string(body))
	exec(admin, arm, []string{digest})
	physical := platformconfig.HostedAddressHold{EdgeID: hold.EdgeID, EdgeGroupID: hold.EdgeGroupID, Address: hold.PublicIPv4}
	proposal := platformconfig.HostedScopeProposal{Physical: []platformconfig.HostedAddressHold{physical}, Eligible: []platformconfig.HostedAddressHold{physical}}
	hosted, err := admin.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	defer hosted.Rollback()
	for _, statement := range []string{
		`CREATE TEMP TABLE fugue_edge_nodes(id text PRIMARY KEY, edge_group_id text, public_ipv4 text, public_ipv6 text)`,
		`CREATE TEMP TABLE fugue_platform_consumer_retirements(consumer_id text, artifact_kind text, scope_key text)`,
		`INSERT INTO pg_temp.fugue_edge_nodes VALUES('edge-a','edge-group-a','192.0.2.1','')`,
	} {
		if _, err := hosted.ExecContext(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	if err := pgCheckHostedPhysicalWithRecovery(ctx, hosted, proposal, []platformproducer.OfflineEdge{hold}, now, true); err != nil {
		t.Fatalf("hosted reader did not see migrated evidence: %v", err)
	}
	if err := pgCheckHostedPhysicalWithRecovery(ctx, hosted, proposal, []platformproducer.OfflineEdge{hold}, now, false); !errors.Is(err, ErrConflict) {
		t.Fatalf("legacy reader treated the tombstone as recovery evidence: %v", err)
	}
}
