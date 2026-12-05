package store

import (
	"crypto/ed25519"
	"database/sql"
	"encoding/json"
	"testing"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformproducer/offlinerecovery"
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
	static := create("fixture-static", model.PlatformArtifactKindPlatformIntent, "global", "static-v1", platformconfig.PlatformIntent{
		SchemaVersion: platformconfig.SchemaVersion, Scope: "global", Generation: "static-v1",
	})
	dns := create("fixture-dns", model.PlatformArtifactKindPolicySnapshot, "global", "dns-v1", map[string]any{"fixture": "signed"})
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

	got, err := PreviewAPIRouteRecovery(ctx, db, keys, false)
	want := offlinerecovery.ReleaseBinding{ReleaseID: "fixture-active", ReleaseVersion: 7, ReleaseFence: 9,
		PolicyID: gate.ID, PolicyDigest: gate.ContentHash, StaticIntentDigest: static.ContentHash, DNSPolicyDigest: dns.ContentHash}
	if err != nil || got.Binding != want || got.At.IsZero() || got.Schedule.Declarations != 0 || got.Schedule.Due != 0 ||
		!platformproducer.ValidDigest(got.Schedule.InputDigest) || !platformproducer.ValidDigest(got.Schedule.DueDigest) {
		t.Fatalf("unexpected baseline: %+v, %v", got, err)
	}
	public, private, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	signed, err := SignCurrentRouteRecoveryProjection(ctx, db, private, keys, want.ReleaseID, want.ReleaseVersion, want.ReleaseFence)
	if err != nil {
		t.Fatal(err)
	}
	projection, err := offlinerecovery.VerifyRouteProjection(public, time.Now(), want, signed.Body, signed.Signature)
	if err != nil || projection.Binding != want || len(projection.RouteHolds) != 0 || projection.IssuedAt.Before(got.At) {
		t.Fatalf("unexpected signed projection: %+v, %v", projection, err)
	}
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
