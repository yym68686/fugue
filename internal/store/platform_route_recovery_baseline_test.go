package store

import (
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformproducer/offlinerecovery"
	"fugue/internal/platformproducer/offlinerecovery/checkpointpg"
	"fugue/internal/platformsafety"
	"fugue/internal/testpostgres"
)

func TestPostgresRouteRecoveryBaselineReadsSignedInputsWithoutProjection(t *testing.T) {
	db, err := sql.Open("pgx", testpostgres.Database(t, ""))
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
		a, err = pgInsertPlatformArtifact(ctx, db, a)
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
	// Use the same envelope, exact release binding, and last-attempt SQL as
	// the Guardian. This disposable database is the only place we install it.
	exec(`INSERT INTO fugue_platform_ownership.route_projection
		SELECT true,$1,$2,$3,p.id,p.content_hash,p.provenance_json,d.id,d.content_hash,d.provenance_json,
		       s.id,s.content_hash,s.provenance_json,$7,$8
		FROM fugue_platform_artifacts p, fugue_platform_artifacts d, fugue_platform_artifacts s
		WHERE p.id=$4 AND d.id=$5 AND s.id=$6`, want.ReleaseID, want.ReleaseVersion, want.ReleaseFence, gate.ID, dns.ID, static.ID, signed.Body, signed.Signature)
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
	exec("UPDATE fugue_platform_release_lanes SET frozen=false,fencing_token=10 WHERE lane_key=$1", lane)
	refuses("stale release fence", keys)
	exec("UPDATE fugue_platform_release_lanes SET fencing_token=9 WHERE lane_key=$1", lane)
	exec("UPDATE fugue_platform_artifacts SET provenance_json='{}' WHERE id=$1", dns.ID)
	refuses("tampered DNS inputs", keys)
}
