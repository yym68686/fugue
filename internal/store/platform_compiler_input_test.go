package store

import (
	"context"
	"encoding/json"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/schemamigrate"
	"fugue/internal/testkit"
)

func TestCompilerInputPhysicalEvidenceSurvivesPostgresJSONB(t *testing.T) {
	dsn := os.Getenv("FUGUE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("disposable PostgreSQL not configured")
	}
	parsed, err := url.Parse(dsn)
	testkit.Require(t, !(err != nil || parsed.Hostname() != "127.0.0.1" || !strings.Contains(parsed.Path, "fugue_test")), "requires disposable loopback PostgreSQL")
	testCompilerPhysicalEvidence(t, dsn)
}

func testCompilerPhysicalEvidence(t *testing.T, dsn string) {
	t.Helper()
	if dsn != "" {
		for _, migrate := range []func(context.Context, string) error{schemamigrate.MigratePlatformState, schemamigrate.MigrateImageCacheManifestGraph, schemamigrate.MigrateEdgeInstanceFencing, schemamigrate.MigrateSourceUploadSessions} {
			mustNoErr(t, migrate(context.Background(), dsn))
		}
	}
	state := New(dsn)
	mustNoErr(t, state.Init())
	if dsn != "" {
		defer state.db.Close()
	}
	snapshot := platformconfig.RuntimeSnapshot{IntentGeneration: "intent-a", DNSSelections: []platformconfig.DNSSelectionObservation{{
		NodeID: "dns-a", Hostname: "app.example.test", PhysicalEvidence: json.RawMessage(`{"snapshot":{"z":1,"a":{"z":2,"a":3}},"result":{"z":4,"a":5}}`),
	}}}
	digest, err := platformconfig.RuntimeSnapshotDigest(snapshot)
	mustNoErr(t, err)
	mustNoErr(t, state.EnsurePlatformCompilerInput(snapshot, digest))
	stored, err := state.GetPlatformArtifactContent(digest)
	mustNoErr(t, err)
	if actual, err := platformconfig.RuntimeSnapshotContentDigest(stored.Content); err != nil || actual != digest {
		t.Fatal("stored physical input digest changed", actual, err)
	}
	snapshot.DNSSelections[0].PhysicalEvidence = json.RawMessage(`{"snapshot":{"z":9,"a":{"z":2,"a":3}},"result":{"z":4,"a":5}}`)
	if err := state.EnsurePlatformCompilerInput(snapshot, digest); err == nil {
		t.Fatal("modified physical input retained under an unrelated digest")
	}
}
func TestCompilerInputRetentionPostgres(t *testing.T) {
	dsn := os.Getenv("FUGUE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("disposable PostgreSQL not configured")
	}
	u, err := url.Parse(dsn)
	testkit.Require(t, !(err != nil || u.Hostname() != "127.0.0.1" || !strings.Contains(u.Path, "fugue_test")), "requires disposable loopback PostgreSQL")
	testCompilerInputRetention(t, dsn)
}

func testCompilerInputRetention(t *testing.T, dsn string) {
	s := New(dsn)
	mustNoErr(t, s.Init())

	defer s.db.Close()

	now := time.Now().UTC()
	snapshot := platformconfig.RuntimeSnapshot{IntentGeneration: model.NewID("intent"), PolicyGeneration: "policy", CapturedAt: &now, Facts: map[string]any{"source": "fixed", "weight": 0.25}}
	digest, err := platformconfig.RuntimeSnapshotDigest(snapshot)
	mustNoErr(t, err)
	testkit.NoErr(t, s.EnsurePlatformCompilerInput(snapshot, digest))
	before, err := s.GetPlatformArtifactContent(digest)
	mustNoErr(t, err)
	got, err := platformconfig.DecodeRuntimeSnapshotContent(before.Content)
	testkit.Require(t, !(err != nil || got.CapturedAt == nil || !got.CapturedAt.Equal(now) || got.Facts["source"] != "fixed"), "stored input differs", err)
	if actual, err := platformconfig.RuntimeSnapshotDigest(got); err != nil || actual != digest {
		t.Fatal("stored input cannot reproduce lineage", err)
	}
	if err = s.EnsurePlatformCompilerInput(snapshot, digest); err != nil {
		t.Fatal("retry failed", err)
	}
	after, err := s.GetPlatformArtifactContent(digest)
	testkit.Require(t, !(err != nil || !before.CreatedAt.Equal(after.CreatedAt) || !before.UpdatedAt.Equal(after.UpdatedAt)), "retry mutated input", err)

	result, err := s.db.Exec(`UPDATE fugue_platform_input_hot_chunks SET data=data || ' '::bytea WHERE content_hash=$1`, digest)
	mustNoErr(t, err)
	if rows, err := result.RowsAffected(); err != nil || rows == 0 {
		t.Fatal("corruption fixture did not change current stored input", rows, err)
	}

	if err = s.EnsurePlatformCompilerInput(snapshot, digest); err == nil {
		t.Fatal("corrupt input silently replaced")
	}
}
