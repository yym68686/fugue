package store

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/json"
	"errors"
	"net/url"
	"testing"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformproducer/offlinerecovery"
	"fugue/internal/platformproducer/offlinerecovery/checkpointpg"
	"fugue/internal/platformsafety"
	"fugue/internal/schemamigrate"
	"fugue/internal/testpostgres"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestPostgresRouteRecoveryBaselineReadsSignedInputsWithoutProjection(t *testing.T) {
	dsn := testpostgres.Database(t, "")
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	keys := bundleauth.NewKeyring("synthetic-route-recovery-artifact-key", "fixture", "", "", nil)
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	roleName := model.NewID("projection_installer")
	role := pgx.Identifier{roleName}.Sanitize()
	defer func() {
		if _, err := db.ExecContext(context.Background(), "DROP OWNED BY "+role+"; DROP ROLE "+role); err != nil {
			t.Error(err)
		}
	}()
	exec("CREATE ROLE " + role + " LOGIN NOINHERIT PASSWORD 'projection-install-fixture'")
	exec("ALTER ROLE " + role + " SET default_transaction_read_only TO on")
	installDSN, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	installDSN.User = url.UserPassword(roleName, "projection-install-fixture")
	installer, err := sql.Open("pgx", installDSN.String())
	if err != nil {
		t.Fatal(err)
	}
	defer installer.Close()
	authorizerName := model.NewID("projection_authorizer")
	authorizerRole := pgx.Identifier{authorizerName}.Sanitize()
	defer func() {
		if _, err := db.ExecContext(context.Background(), "DROP OWNED BY "+authorizerRole+"; DROP ROLE "+authorizerRole); err != nil {
			t.Error(err)
		}
	}()
	exec("CREATE ROLE " + authorizerRole + " LOGIN NOINHERIT PASSWORD 'projection-authorization-fixture'")
	exec("ALTER ROLE " + authorizerRole + " SET default_transaction_read_only TO on")
	authorizerDSN := *installDSN
	authorizerDSN.User = url.UserPassword(authorizerName, "projection-authorization-fixture")
	authorizer, err := sql.Open("pgx", authorizerDSN.String())
	if err != nil {
		t.Fatal(err)
	}
	defer authorizer.Close()
	exec("GRANT USAGE ON SCHEMA fugue_platform_ownership TO " + authorizerRole)
	const authorizationRead = "fugue_platform_ownership.read_route_projection_authorization_v1(text,bigint,bigint)"
	const authorizationWrite = "fugue_platform_ownership.authorize_route_projection_v1(text,bigint,bigint,bytea,bytea,bytea)"
	exec("GRANT EXECUTE ON FUNCTION " + authorizationRead + ", " + authorizationWrite + " TO " + authorizerRole)
	for range 2 {
		if err := schemamigrate.MigrateRouteProjectionInstaller(ctx, dsn); err != nil {
			t.Fatal(err)
		}
		if err := schemamigrate.MigrateRouteProjectionAuthorization(ctx, dsn); err != nil {
			t.Fatal(err)
		}
	}
	exec("GRANT USAGE ON SCHEMA fugue_platform_ownership TO " + role)
	mustDeny := func(login *sql.DB, q string) {
		t.Helper()
		tx, err := login.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if _, err := tx.ExecContext(ctx, `SET TRANSACTION READ WRITE`); err != nil {
			t.Fatal(err)
		}
		_, err = tx.ExecContext(ctx, q)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "42501" {
			t.Fatalf("installer denial not enforced for %s: %v", q, err)
		}
	}
	call := `SELECT fugue_platform_ownership.install_route_projection_v1(NULL,NULL)`
	mustDeny(installer, call)
	const function = "FUNCTION fugue_platform_ownership.install_route_projection_v1(bytea,bytea)"
	exec("GRANT EXECUTE ON " + function + " TO PUBLIC")
	if err := schemamigrate.MigrateRouteProjectionInstaller(ctx, dsn); err == nil {
		t.Fatal("migration accepted existing installation access for PUBLIC")
	}
	exec("REVOKE EXECUTE ON " + function + " FROM PUBLIC")
	exec("GRANT EXECUTE ON " + function + " TO " + role)
	if err := schemamigrate.MigrateRouteProjectionInstaller(ctx, dsn); err != nil {
		t.Fatalf("migration did not preserve a scoped installer grant: %v", err)
	}
	for _, forbidden := range []string{
		`SELECT * FROM public.fugue_platform_artifacts`,
		`SELECT * FROM public.fugue_meta`,
		`SELECT * FROM fugue_platform_ownership.route_projection_install_source_v1('fixture',1,1)`,
		`SELECT * FROM fugue_platform_ownership.route_projection_install_intent`,
		`SELECT * FROM fugue_platform_ownership.read_route_projection_v1()`,
		`DELETE FROM fugue_platform_ownership.route_projection`,
		`SELECT fugue_platform_ownership.arm_route_checkpoints_v1(ARRAY['fixture'])`,
	} {
		mustDeny(installer, forbidden)
	}
	for _, forbidden := range []string{
		call,
		`SELECT * FROM public.fugue_platform_artifacts`,
		`SELECT * FROM public.fugue_meta`,
		`SELECT * FROM fugue_platform_ownership.route_projection_install_source_v1('fixture',1,1)`,
		`SELECT * FROM fugue_platform_ownership.route_projection_install_intent`,
		`DELETE FROM fugue_platform_ownership.route_projection`,
	} {
		mustDeny(authorizer, forbidden)
	}
	mustDeny(installer, `SELECT * FROM fugue_platform_ownership.read_route_projection_authorization_v1('fixture',1,1)`)
	mustDeny(installer, `SELECT fugue_platform_ownership.authorize_route_projection_v1('fixture',1,1,NULL,NULL,NULL)`)
	create := func(id, kind, scope, generation string, content any) model.PlatformArtifact {
		t.Helper()
		raw, err := json.Marshal(content)
		if err != nil {
			t.Fatal(err)
		}
		var body map[string]any
		if err := json.Unmarshal(raw, &body); err != nil {
			t.Fatal(err)
		}
		now := time.Now().UTC().Truncate(time.Microsecond)
		digest, err := platformconfig.Digest(body)
		if err != nil {
			t.Fatal(err)
		}
		a, err := platformsafety.SignPlatformArtifact(model.PlatformArtifact{
			ID: id, ArtifactKind: kind, ScopeKey: scope, Scope: model.PlatformArtifactScope{ScopeType: "global", Key: scope},
			SchemaVersion: model.PlatformArtifactSchemaVersionV1, Generation: generation, GenerationSequence: 1,
			Status: model.PlatformArtifactStatusValidated, Content: body, ContentHash: digest,
			CreatedByType: model.ActorTypeBootstrap, CreatedByID: "fixture", CreatedAt: now, UpdatedAt: now,
		}, keys)
		if err != nil {
			t.Fatal(err)
		}
		reference := id == "fixture-dns"
		if reference {
			exec(`INSERT INTO public.fugue_platform_artifact_contents
				(content_hash,content_json,size_bytes,content_kind,created_at,updated_at)
				VALUES ($1,$2::jsonb,$3,'platform-artifact-v1',$4,$4)`, digest, raw, len(raw), now)
		}
		a, err = pgInsertPlatformArtifact(ctx, db, a, reference)
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	hold := platformproducer.OfflineEdge{EdgeID: "fixture-edge", EdgeGroupID: "edge-group-a", PublicIPv4: "8.8.8.8", Reason: "maintenance",
		Recovery: &platformproducer.OfflineEdgeRecoveryPolicy{Hostname: "recovery.example.test", Path: "/",
			ProbeIntervalSeconds: 300, ProbeTimeoutSeconds: 5, SuccessThreshold: 3, FailureThreshold: 1, FreshnessSeconds: 1800}}
	static := create("fixture-static", model.PlatformArtifactKindPlatformIntent, "global", "static-v1", platformconfig.PlatformIntent{
		SchemaVersion: platformconfig.SchemaVersion, Scope: "global", Generation: "static-v1",
		DNSConsumers: []platformconfig.DNSConsumerIntent{{NodeID: "dns-a", EdgeGroupID: hold.EdgeGroupID, Zones: []string{"example.test"}, ProbeLabel: "probe", ProbeTTL: 60}},
		Routes: []platformconfig.RouteIntent{{Hostname: hold.Recovery.Hostname, Kind: model.EdgeRouteKindPlatform,
			UpstreamURL: "http://127.0.0.1:8080", RoutePolicy: model.EdgeRoutePolicyEnabled, Enabled: true}},
	})
	probe := &platformconfig.ReadinessProbePolicy{ProbeIntervalSeconds: 30, ProbeTimeoutSeconds: 5, FactFreshnessSeconds: 120, MaxConcurrency: 8, MaxProbes: 4096}
	dns := create("fixture-dns", model.PlatformArtifactKindPolicySnapshot, "global", "dns-v1", platformproducer.ProjectionPolicyInput{
		SchemaVersion: platformconfig.SchemaVersion, Scope: "global", Generation: "dns-v1",
		DNSPlacementMode: platformconfig.DNSPlacementConsumerReadiness, OfflineEdges: []platformproducer.OfflineEdge{hold},
		DNSQueryPolicy: &platformconfig.DNSQueryPolicy{RankingMode: "disabled", PreferenceMode: "runtime_locality", MinimumTTLSeconds: 60, MaximumTTLSeconds: 120},
		DNSReadiness:   probe, TLSReadiness: probe,
		Authorities: []platformconfig.DNSAuthorityPolicy{{NodeID: "dns-a", Zone: "example.test", Nameservers: []string{"ns.example.test"},
			TTLSeconds: 60, RefreshSeconds: 300, RetrySeconds: 60, ExpireSeconds: 3600}},
		Clients: []platformconfig.DNSClientPolicy{{NodeID: "dns-a"}},
		Cohorts: []platformconfig.TrafficRolloutCohort{{ID: "fixture", EdgeGroupIDs: []string{hold.EdgeGroupID}}},
	})
	gate := create("fixture-gate", model.PlatformArtifactKindPolicySnapshot, platformproducer.Scope, "producer-v1", platformproducer.Policy{
		SchemaVersion: platformproducer.Schema, Mode: "shadow", Generation: "producer-v1",
		TargetScope: "global", InputSource: "business-static-intent", IntervalSeconds: 30, RefreshSeconds: 120,
		StaticIntentArtifactID: static.ID, StaticIntentDigest: static.ContentHash, DNSPolicyArtifactID: dns.ID, DNSPolicyDigest: dns.ContentHash,
	})
	const lane = "policy_snapshot|platform-config-producer|shadow"
	exec(`INSERT INTO fugue_platform_artifact_releases
		(id,artifact_id,artifact_kind,scope_key,generation,release_channel,status,released_at,created_at,updated_at,lane_key,version,fencing_token)
		VALUES ('fixture-active',$1,'policy_snapshot','platform-config-producer',$2,'shadow','active',now(),now(),now(),$3,7,9)`,
		gate.ID, gate.Generation, lane)
	exec(`INSERT INTO fugue_platform_release_lanes(lane_key,artifact_kind,scope_key,release_channel,fencing_token,version,active_release_id,updated_at)
		VALUES ($1,'policy_snapshot','platform-config-producer','shadow',9,7,'fixture-active',now())`, lane)

	want := offlinerecovery.ReleaseBinding{ReleaseID: "fixture-active", ReleaseVersion: 7, ReleaseFence: 9,
		PolicyID: gate.ID, PolicyDigest: gate.ContentHash, StaticIntentDigest: static.ContentHash, DNSPolicyDigest: dns.ContentHash}
	storageKey := observationCheckpointKey(platformproducer.OfflineRecoveryKey(hold))
	oldAttempt := time.Now().UTC().Add(-time.Hour).Truncate(time.Microsecond)
	oldPayload := `{"last_attempt":"` + oldAttempt.Format(time.RFC3339Nano) + `"}`
	exec(`INSERT INTO fugue_meta(key,value) VALUES ($1,$2)`, storageKey, oldPayload)
	public, private, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	signed, err := SignCurrentRouteRecoveryProjection(ctx, db, private, keys, want.ReleaseID, want.ReleaseVersion, want.ReleaseFence)
	if err != nil {
		t.Fatal(err)
	}
	// The API baseline must yield a nonempty schedule before any projection
	// has been installed. The sign-only command must not have stored it.
	got, err := PreviewAPIRouteRecovery(ctx, db, keys, false)
	if err != nil || got.Binding != want || got.At.IsZero() || got.Schedule.Declarations != 1 || got.Schedule.Due != 1 ||
		!platformproducer.ValidDigest(got.Schedule.InputDigest) || !platformproducer.ValidDigest(got.Schedule.DueDigest) {
		t.Fatalf("unexpected baseline: %+v, %v", got, err)
	}
	if _, err := checkpointpg.ReadProjection(ctx, db, public, got.At); !errors.Is(err, checkpointpg.ErrProjectionUnavailable) {
		t.Fatalf("preview or signer installed a projection: %v", err)
	}
	projection, err := offlinerecovery.VerifyRouteProjection(public, time.Now(), want, signed.Body, signed.Signature)
	if err != nil || projection.Binding != want || len(projection.RouteHolds) != 1 || len(projection.RouteKeys) != 1 ||
		projection.RouteKeys[0] != platformproducer.OfflineRecoveryDigest(hold) || projection.IssuedAt.After(got.At) {
		t.Fatalf("unexpected signed projection: %+v, %v", projection, err)
	}
	authorize := func(envelope SignedRouteRecoveryProjection) error {
		_, err := AuthorizeRouteRecoveryProjection(ctx, authorizer, public, keys, want.ReleaseID, want.ReleaseVersion, want.ReleaseFence, envelope)
		return err
	}
	install := func(envelope SignedRouteRecoveryProjection) error {
		return InstallAuthorizedRouteRecoveryProjection(ctx, installer, envelope)
	}
	refuseInstall := func(reason string, envelope SignedRouteRecoveryProjection) {
		t.Helper()
		if err := install(envelope); err == nil {
			t.Fatalf("installer accepted %s", reason)
		}
	}
	tampered := signed
	tampered.Signature = bytes.Clone(signed.Signature)
	tampered.Signature[0] ^= 1
	if err := authorize(tampered); err == nil {
		t.Fatal("authorizer accepted a bad signature")
	}
	refuseInstall("a bad signature", tampered)
	forged := projection
	forged.RouteHolds, forged.RouteKeys = nil, nil
	forgedBody, err := json.Marshal(forged)
	if err != nil {
		t.Fatal(err)
	}
	forgedEnvelope := SignedRouteRecoveryProjection{Body: forgedBody,
		Signature: ed25519.Sign(private, append([]byte(forged.Schema+"\x00"), forgedBody...))}
	if err := authorize(forgedEnvelope); err == nil {
		t.Fatal("authorizer accepted a signed noncanonical projection")
	}
	refuseInstall("a signed projection with different decisions", forgedEnvelope)
	refuseInstall("an exact envelope without authorization", signed)
	if err := authorize(signed); err != nil {
		t.Fatalf("could not authorize exact projection: %v", err)
	}
	refuseInstall("a different signature after authorization", tampered)
	exec(`UPDATE fugue_platform_ownership.route_projection_install_intent SET expires_at=clock_timestamp()-interval '1s'`)
	refuseInstall("an expired authorization", signed)
	if err := authorize(signed); err != nil {
		t.Fatal(err)
	}
	exec(`UPDATE public.fugue_platform_artifacts SET metadata_json='{"changed":"yes"}' WHERE id=$1`, dns.ID)
	refuseInstall("changed source metadata with the same lane and artifact IDs", signed)
	metadata, err := json.Marshal(dns.Metadata)
	if err != nil {
		t.Fatal(err)
	}
	exec(`UPDATE public.fugue_platform_artifacts SET metadata_json=$2::jsonb WHERE id=$1`, dns.ID, metadata)
	// A writer that already holds the lane or an artifact prevents the
	// installer from persisting a projection derived from the old snapshot.
	for _, locked := range []string{
		`SELECT 1 FROM fugue_platform_release_lanes WHERE lane_key='policy_snapshot|platform-config-producer|shadow' FOR UPDATE`,
		`SELECT 1 FROM fugue_platform_artifact_contents WHERE content_hash=(SELECT content_ref_hash FROM fugue_platform_artifacts WHERE id='fixture-dns') FOR UPDATE`,
		`SELECT 1 FROM fugue_platform_artifacts WHERE id='fixture-dns' FOR UPDATE`,
	} {
		func() {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			var present int
			if err := tx.QueryRowContext(ctx, locked).Scan(&present); err != nil {
				t.Fatal(err)
			}
			refuseInstall("an input locked by another writer", signed)
		}()
	}
	if _, err := checkpointpg.ReadProjection(ctx, db, public, got.At); !errors.Is(err, checkpointpg.ErrProjectionUnavailable) {
		t.Fatalf("a refused install left a projection: %v", err)
	}
	if err := install(signed); err != nil {
		t.Fatalf("failed to install the exact projection: %v", err)
	}
	if err := install(signed); err != nil {
		t.Fatalf("an exact retry was not idempotent: %v", err)
	}
	next, err := SignCurrentRouteRecoveryProjection(ctx, db, private, keys, want.ReleaseID, want.ReleaseVersion, want.ReleaseFence)
	if err != nil {
		t.Fatal(err)
	}
	if err := authorize(next); err == nil {
		t.Fatal("different envelope displaced a live authorization")
	}
	refuseInstall("a different envelope at the same fence", next)
	guardianPreview := func() (offlinerecovery.SchedulePreview, error) {
		t.Helper()
		tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		p, err := checkpointpg.ReadProjection(ctx, tx, public, got.At)
		if err != nil {
			return offlinerecovery.SchedulePreview{}, err
		}
		if p.Binding != want {
			t.Fatalf("Guardian compared a different release: %+v", p.Binding)
		}
		schedule, err := offlinerecovery.PreviewVerifiedRoutes(ctx, got.At, p.RouteHolds, func(ctx context.Context, key string) (time.Time, error) {
			return checkpointpg.PreviewLastAttempt(ctx, tx, key)
		})
		if err != nil {
			return offlinerecovery.SchedulePreview{}, err
		}
		return schedule, tx.Commit()
	}
	if schedule, err := guardianPreview(); err != nil || schedule != got.Schedule {
		t.Fatalf("Guardian differs on the same due work: %+v, %v; API: %+v", schedule, err, got.Schedule)
	}
	var checkpoint string
	if err := db.QueryRowContext(ctx, `SELECT value FROM public.fugue_meta WHERE key=$1`, storageKey).Scan(&checkpoint); err != nil || checkpoint != oldPayload {
		t.Fatalf("shadow reads changed the original checkpoint: %v", err)
	}
	var untouched bool
	if err := db.QueryRowContext(ctx, `SELECT NOT EXISTS (SELECT FROM fugue_platform_ownership.writer)
		AND NOT EXISTS (SELECT FROM fugue_platform_ownership.recovery_checkpoint)`).Scan(&untouched); err != nil || !untouched {
		t.Fatalf("the projection installer granted ownership or changed checkpoint custody: %v", err)
	}
	exec(`UPDATE fugue_meta SET value=$2 WHERE key=$1`, storageKey, `{"last_attempt":"`+got.At.Format(time.RFC3339Nano)+`"}`)
	if schedule, err := guardianPreview(); err != nil || schedule.Declarations != 1 || schedule.Due != 0 || schedule.InputDigest == got.Schedule.InputDigest || schedule.DueDigest == got.Schedule.DueDigest {
		t.Fatalf("Guardian missed the changed checkpoint: %+v, %v", schedule, err)
	}
	exec(`UPDATE fugue_meta SET value='{"last_attempt":"invalid"}' WHERE key=$1`, storageKey)
	if _, err := guardianPreview(); err == nil {
		t.Fatal("Guardian accepted a malformed checkpoint")
	}
	if _, err := PreviewAPIRouteRecovery(ctx, db, keys, false); err == nil {
		t.Fatal("API accepted a malformed checkpoint")
	}
	exec(`UPDATE fugue_meta SET value=$2 WHERE key=$1`, storageKey, oldPayload)
	for _, stale := range []offlinerecovery.ReleaseBinding{
		{ReleaseID: "wrong-release", ReleaseVersion: 7, ReleaseFence: 9},
		{ReleaseID: want.ReleaseID, ReleaseVersion: 6, ReleaseFence: 9},
		{ReleaseID: want.ReleaseID, ReleaseVersion: 7, ReleaseFence: 8},
	} {
		if signed, err := SignCurrentRouteRecoveryProjection(ctx, db, private, keys, stale.ReleaseID, stale.ReleaseVersion, stale.ReleaseFence); err == nil || signed.Body != nil || signed.Signature != nil {
			t.Fatalf("signer accepted a different release: %+v, %v", stale, err)
		}
	}
	refuses := func(reason string, keyring bundleauth.Keyring) {
		t.Helper()
		if got, err := PreviewAPIRouteRecovery(ctx, db, keyring, false); err == nil || got != (RouteRecoveryBaseline{}) {
			t.Fatalf("baseline accepted %s: %+v, %v", reason, got, err)
		}
		if signed, err := SignCurrentRouteRecoveryProjection(ctx, db, private, keyring, want.ReleaseID, want.ReleaseVersion, want.ReleaseFence); err == nil || signed.Body != nil || signed.Signature != nil {
			t.Fatalf("signer accepted %s: %v", reason, err)
		}
	}
	refuses("wrong artifact verifier", bundleauth.Keyring{})
	exec("UPDATE fugue_platform_release_lanes SET frozen=true WHERE lane_key=$1", lane)
	refuses("frozen lane", keys)
	refuseInstall("a frozen release", signed)
	exec("UPDATE fugue_platform_release_lanes SET frozen=false,fencing_token=10 WHERE lane_key=$1", lane)
	refuses("stale release fence", keys)
	refuseInstall("the previous release fence", signed)
	exec("UPDATE fugue_platform_release_lanes SET fencing_token=9 WHERE lane_key=$1", lane)
	exec("UPDATE fugue_platform_artifacts SET provenance_json='{}' WHERE id=$1", dns.ID)
	refuses("tampered DNS inputs", keys)
	refuseInstall("unverified DNS inputs", signed)
	provenance, err := json.Marshal(dns.Provenance)
	if err != nil {
		t.Fatal(err)
	}
	exec("UPDATE fugue_platform_artifacts SET provenance_json=$2::jsonb WHERE id=$1", dns.ID, provenance)
	exec("UPDATE fugue_platform_artifact_releases SET version=8,fencing_token=10 WHERE id='fixture-active'")
	exec("UPDATE fugue_platform_release_lanes SET version=8,fencing_token=10 WHERE lane_key=$1", lane)
	refuseInstall("replay following a valid release transition", signed)
	next, err = SignCurrentRouteRecoveryProjection(ctx, db, private, keys, want.ReleaseID, 8, 10)
	if err != nil {
		t.Fatal(err)
	}
	exec(`UPDATE fugue_platform_ownership.route_projection_install_intent SET expires_at=clock_timestamp()-interval '1s'`)
	if installed, err := AuthorizeRouteRecoveryProjection(ctx, authorizer, public, keys, want.ReleaseID, 8, 10, next); err != nil || installed.ReleaseFence != 10 {
		t.Fatalf("could not authorize the exact new fence: %+v, %v", installed, err)
	}
	if err := install(next); err != nil {
		t.Fatalf("newer exact fence could not replace the previous envelope: %v", err)
	}
}
