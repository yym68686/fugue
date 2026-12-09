package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/model"
	"fugue/internal/observationstorage"
	"fugue/internal/platformconfig"
	"fugue/internal/platformsafety"
	"fugue/internal/schemamigrate"
	"fugue/internal/testkit"
	"fugue/internal/testpostgres"
)

func TestPostgresPeriodicQualityEvidenceFencePreservesForegroundAdmission(t *testing.T) {
	address := testpostgres.Database(t, "")
	db, err := openPostgresDatabase(address)
	mustNoErr(t, err)
	t.Cleanup(func() { _ = db.Close() })
	s := &Store{db: db, databaseURL: address}
	ctx := t.Context()
	mustNoErr(t, s.ensureDatabaseReady())
	for _, statement := range []string{schemamigrate.CompilerInputLifecycleSQL, schemamigrate.CompilerInputZeroTempSQL, schemamigrate.PlatformQualityEvidenceRetentionSQL} {
		testkit.NoErr(t, testkit.Err(s.db.ExecContext(ctx, statement)))
	}
	now := time.Now().UTC()
	digest := func(n string) string { return "sha256:" + strings.Repeat(n, 64) }
	seedExpired := func(key string) {
		t.Helper()
		testkit.NoErr(t, testkit.Err(s.db.ExecContext(ctx, `INSERT INTO fugue_platform_quality_evidence
  (content_hash, evidence, size_bytes, created_at, expires_at) VALUES ($1, $2, 1, $3, $4)`,
			key, []byte("a"), now.Add(-2*time.Hour), now.Add(-time.Hour))))
	}
	assertPresent := func(key string, want bool) {
		t.Helper()
		var exists bool
		err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fugue_platform_quality_evidence WHERE content_hash=$1)`, key).Scan(&exists)
		testkit.Requiref(t, !(err != nil || exists != want), "evidence present=%t, want %t: %v", exists, want, err)
	}
	seedExpired(digest("a"))
	empty := platformconfig.RuntimeSnapshot{}
	emptyDigest, err := platformconfig.RuntimeSnapshotDigest(empty)
	mustNoErr(t, err)
	mustNoErr(t, s.qualityEvidence.Admit(ctx, db, empty, emptyDigest, now))
	assertPresent(digest("a"), true)
	createRole := func(prefix string) string {
		t.Helper()
		role := quotePostgresIntegrationIdentifier(t, model.NewID(prefix))
		testkit.NoErr(t, testkit.Err(db.ExecContext(ctx, `CREATE ROLE `+role+` NOLOGIN`)))
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			if _, err := db.ExecContext(cleanup, `DROP OWNED BY `+role+`; DROP ROLE `+role); err != nil {
				t.Error("clean up disposable test role: ", err)
			}
		})
		return role
	}
	workerRole := createRole("quality_worker_test")
	testkit.NoErr(t, testkit.Err(s.db.ExecContext(ctx, fmt.Sprintf(`
GRANT USAGE ON SCHEMA fugue_observation_maintenance TO %[1]s;
GRANT SELECT ON fugue_observation_maintenance.quality_evidence_worker_progress TO %[1]s;
GRANT EXECUTE ON FUNCTION fugue_observation_maintenance.prune_quality_evidence_v1() TO %[1]s;`, workerRole))))
	worker, err := s.db.Conn(ctx)
	mustNoErr(t, err)
	defer worker.Close()
	testkit.NoErr(t, testkit.Err(worker.ExecContext(ctx, `SET ROLE `+workerRole)))
	defer worker.ExecContext(ctx, `RESET ROLE`)
	testkit.WantErr(t, testkit.Err(worker.ExecContext(ctx, `SELECT evidence FROM fugue_platform_quality_evidence`)), "retention role could read raw evidence")
	testkit.WantErr(t, testkit.Err(worker.ExecContext(ctx, `SELECT key FROM fugue_meta`)), "retention role could read shared metadata")
	testkit.WantErr(t, testkit.Err(worker.ExecContext(ctx, `UPDATE fugue_observation_maintenance.quality_evidence_progress SET total_deleted=0`)), "retention role could forge durable progress")
	report, err := observationstorage.ReadQualityEvidenceRetentionProgress(ctx, worker)
	testkit.Requiref(t, !(err != nil || report.Owner != "api" || report.CompletedPasses != 0 || !report.CompletedAt.IsZero()), "standby report: %+v, %v", report, err)
	queryPass := func(db interface {
		QueryRowContext(context.Context, string, ...any) *sql.Row
	}, wantState string, wantDeleted int64) {
		t.Helper()
		var state string
		var deleted int64
		var at sql.NullTime
		err := db.QueryRowContext(ctx, `SELECT * FROM fugue_observation_maintenance.prune_quality_evidence_v1()`).Scan(&state, &deleted, &at)
		testkit.Requiref(t, !(err != nil || state != wantState || deleted != wantDeleted || at.Valid != (wantState == "completed")), "unexpected expiry pass: state=%q deleted=%d timestamp=%v err=%v", state, deleted, at, err)
	}
	queryPass(worker, "standby", 0)
	assertPresent(digest("a"), true)
	for range 2 {
		testkit.NoErr(t, testkit.Err(s.db.ExecContext(ctx, schemamigrate.PlatformQualityEvidenceRetentionActivateSQL)))
	}
	seedExpired(digest("b"))
	legacy, err := s.db.Conn(ctx)
	mustNoErr(t, err)
	defer legacy.Close()
	legacyRole := createRole("quality_api_test")
	testkit.NoErr(t, testkit.Err(legacy.ExecContext(ctx, fmt.Sprintf(`
GRANT SELECT, DELETE ON public.fugue_platform_quality_evidence TO %[1]s;
SET ROLE %[1]s;`, legacyRole))))
	defer legacy.ExecContext(ctx, `RESET ROLE`)
	if _, err := legacy.ExecContext(ctx, `DELETE FROM fugue_platform_quality_evidence WHERE content_hash=$1`, digest("b")); err == nil ||
		!strings.Contains(err.Error(), "legacy periodic quality evidence deletion fenced") {
		t.Fatalf("rollback binary's old DELETE must be fenced: %v", err)
	}
	admission, err := legacy.BeginTx(ctx, nil)
	mustNoErr(t, err)
	defer admission.Rollback()
	testkit.NoErr(t, testkit.Err(admission.ExecContext(ctx, `SET LOCAL fugue.quality_evidence_admission='v1'`)))
	result, err := admission.ExecContext(ctx, `DELETE FROM fugue_platform_quality_evidence WHERE content_hash=$1`, digest("b"))
	mustNoErr(t, err)
	if touched, err := result.RowsAffected(); err != nil || touched != 1 {
		t.Fatalf("foreground admission deleted %d rows: %v", touched, err)
	}
	mustNoErr(t, admission.Rollback())
	testkit.WantErr(t, testkit.Err(legacy.ExecContext(ctx, `DELETE FROM fugue_platform_quality_evidence WHERE content_hash=$1`, digest("b"))), "foreground admission authorization leaked past the transaction")
	assertPresent(digest("b"), true)
	newEvidence := platformconfig.RuntimeSnapshot{DNSSelections: []platformconfig.DNSSelectionObservation{{PhysicalEvidence: json.RawMessage(`{}`)}}}
	newDigest, err := platformconfig.RuntimeSnapshotDigest(newEvidence)
	mustNoErr(t, err)
	mustNoErr(t, s.qualityEvidence.Admit(ctx, db, newEvidence, newDigest, now))
	assertPresent(digest("a"), false)
	assertPresent(digest("b"), false)
	assertPresent(newDigest, true)

	testkit.NoErr(t, testkit.Err(s.db.ExecContext(ctx, `INSERT INTO fugue_platform_quality_evidence
   (content_hash, evidence, size_bytes, created_at, expires_at)
   SELECT 'sha256:' || repeat('0',60) || lpad(to_hex(i),4,'0'), decode('61','hex'), 1, $1, $2
   FROM generate_series(1,257) AS seed(i)`, now.Add(-2*time.Hour), now.Add(-time.Hour))))
	inFlight, err := s.db.BeginTx(ctx, nil)
	mustNoErr(t, err)
	defer inFlight.Rollback()
	// The worker must respect the database lock used by foreground admission.
	testkit.NoErr(t, testkit.Err(inFlight.ExecContext(ctx, `SELECT pg_advisory_xact_lock(315609238744329)`)))
	queryPass(worker, "busy", 0)
	mustNoErr(t, inFlight.Rollback())
	interrupted, err := worker.BeginTx(ctx, nil)
	mustNoErr(t, err)
	defer interrupted.Rollback()
	queryPass(interrupted, "completed", 256)
	mustNoErr(t, interrupted.Rollback())
	queryPass(worker, "completed", 256)
	queryPass(worker, "completed", 1)
	assertPresent(newDigest, true)
	testkit.NoErr(t, testkit.Err(s.db.ExecContext(ctx, schemamigrate.PlatformQualityEvidenceRetentionSQL)), "retry installation must leave authorization and progress intact")
	testkit.NoErr(t, testkit.Err(worker.ExecContext(ctx, `RESET ROLE`)))
	mustNoErr(t, worker.Close())
	reopened, err := s.db.Conn(ctx)
	mustNoErr(t, err)
	defer reopened.Close()
	testkit.NoErr(t, testkit.Err(reopened.ExecContext(ctx, `SET ROLE `+workerRole)))
	defer reopened.ExecContext(ctx, `RESET ROLE`)
	report, err = observationstorage.ReadQualityEvidenceRetentionProgress(ctx, reopened)
	testkit.Requiref(t, !(err != nil || report.Owner != "worker" || report.CompletedPasses != 2 || report.TotalDeleted != 257 || report.CompletedAt.Before(now)), "reopened worker must see committed progress: %+v, %v", report, err)
}

func compactOnlyStoreFixture(t *testing.T, s *Store) (platformconfig.CompileResult, model.PlatformArtifact) {
	t.Helper()
	s.ConfigurePlatformArtifactSigning(bundleauth.NewKeyring("synthetic-compact-key", "compact", "", "", nil))
	at := time.Now().UTC().Add(-time.Minute)
	c := testkit.Must(platformconfig.Compile(platformconfig.CompileRequest{OmitOriginalInput: true,
		Intent: platformconfig.PlatformIntent{Generation: "intent"}, Policy: platformconfig.PolicySnapshot{Generation: "policy"},
		RuntimeSnapshot: platformconfig.RuntimeSnapshot{CapturedAt: &at, Facts: map[string]any{"replay": strings.Repeat("audit", 1000)}}}))(t)
	mustNoErr(t, s.EnsurePlatformCompilationInputsContext(t.Context(), c))
	var ids []string
	for _, a := range []model.PlatformArtifact{c.IntentArtifact, c.PolicyArtifact, c.RouteArtifact, c.DNSArtifact, c.TLSArtifact} {
		stored, _ := testkit.Must2(s.EnsurePlatformArtifact(a))(t)
		if a.ArtifactKind != model.PlatformArtifactKindPlatformIntent && a.ArtifactKind != model.PlatformArtifactKindPolicySnapshot {
			ids = append(ids, stored.ID)
		}
	}
	parentDraft := platformconfig.BuildReleaseSetArtifact(c.ReleaseSet, ids, time.Now().UTC())
	parentDraft.Metadata[platformconfig.QualityEvidenceDigestMetadata] = c.ReleaseArtifact.Metadata[platformconfig.QualityEvidenceDigestMetadata]
	parent, _ := testkit.Must2(s.EnsurePlatformArtifact(parentDraft))(t)
	return c, parent
}

func TestCompactOnlyColdFileReadsAndRetentionNeedNoOriginal(t *testing.T) {
	path := filepath.Join(t.TempDir(), "postgres-fixture")
	s := newStoreTestDatabase(t, path)
	c, parent := compactOnlyStoreFixture(t, s)
	s = newStoreTestDatabase(t, path)
	s.ConfigurePlatformArtifactSigning(bundleauth.NewKeyring("synthetic-compact-key", "compact", "", "", nil))
	if _, err := s.GetPlatformCompilerInput(c.Lineage.InputSnapshotDigest); !errors.Is(err, ErrNotFound) {
		t.Fatal("complete input persisted", err)
	}
	if got, err := s.GetPlatformArtifactRuntimeInput(parent); err != nil || got.Facts != nil {
		t.Fatal("cold operational read required original", err)
	}
	if err := s.CheckPlatformInputRead(t.Context(), []PlatformInputReadSelection{{ArtifactID: parent.ID, ContentHash: parent.ContentHash}}); err != nil {
		node, _ := compilerInputArtifactRuntimeNode(parent)
		t.Fatal("operational dependency closure required original", err, node.References)
	}
	node := testkit.Must(compilerInputArtifactHotNode(parent))(t)
	for _, ref := range node.References {
		testkit.Require(t, !(ref.Kind == "input" && ref.ID == c.Lineage.InputSnapshotDigest), "new retention closure promised full original")
	}
	if _, err := s.GetPlatformArtifactQualityInputContext(t.Context(), parent, nil); !errors.Is(err, ErrNotFound) {
		t.Fatal("empty quality history was fabricated", err)
	}
}

func TestCompactOnlyPostgresNeverPersistsOriginalAndPoolSurvivesColdStore(t *testing.T) {
	db, address, _ := hotInventoryTestDatabase(t)
	for _, migrate := range []func(context.Context, string) error{schemamigrate.MigrateCompilerInputCodec, schemamigrate.MigrateCompilerInputShared, schemamigrate.MigrateCompilerInputSeparated} {
		mustNoErr(t, migrate(t.Context(), address))
	}
	s := &Store{db: db, databaseURL: address, dbReady: true}
	updateStoragePolicy(t, s, func(settings *storagePolicySnapshot) {
		settings.Policy = StoragePolicy{Version: 1, CompilerInputChunks: true}
		settings.Separated.Policy = compilerInputCodecPolicy{Version: 1, Enabled: true}
	})
	c, parent := compactOnlyStoreFixture(t, s)
	if _, err := s.GetPlatformCompilerInput(c.Lineage.InputSnapshotDigest); !errors.Is(err, ErrNotFound) {
		t.Fatal("PG persisted full original", err)
	}
	fresh := &Store{db: s.db, databaseURL: s.databaseURL, dbReady: true}
	fresh.ConfigurePlatformArtifactSigning(bundleauth.NewKeyring("synthetic-compact-key", "compact", "", "", nil))
	testkit.NoErr(t, testkit.Err(fresh.GetPlatformArtifactRuntimeInput(parent)), "PG cold read required original")
	var bindings int
	if err := s.db.QueryRow(`SELECT count(*) FROM fugue_platform_input_audit_bindings WHERE original_digest=$1`, c.Lineage.InputSnapshotDigest).Scan(&bindings); err != nil || bindings != 0 {
		t.Fatal("new generation created legacy audit obligation", bindings, err)
	}
	at := time.Now().UTC().Add(-time.Minute)
	quality := platformconfig.RuntimeSnapshot{IntentGeneration: "intent", PolicyGeneration: "policy", CapturedAt: &at,
		DNSSelections: []platformconfig.DNSSelectionObservation{{NodeID: "dns-a", Hostname: "app.example.test", ObservedAt: at, PhysicalEvidence: json.RawMessage(`{"original":true}`)}}}
	digest, _ := platformconfig.RuntimeSnapshotDigest(quality)
	mustNoErr(t, s.qualityEvidence.Admit(t.Context(), db, quality, digest, time.Now()))
	parent.Metadata[platformconfig.QualityEvidenceDigestMetadata] = digest
	parent = testkit.Must(platformsafety.SignPlatformArtifact(parent, s.platformArtifactSigningKeyring()))(t)
	if got, err := fresh.GetPlatformArtifactQualityInputContext(t.Context(), parent, nil); err != nil || len(got.DNSSelections) != 1 || string(got.DNSSelections[0].PhysicalEvidence) != `{"original":true}` {
		t.Fatal("PG cold comparison history unavailable", err)
	}
	result := testkit.Must(db.Exec(`UPDATE fugue_platform_quality_evidence
SET created_at=NOW()-interval '15 days', expires_at=NOW()-interval '1 day' WHERE content_hash=$1`, digest))(t)
	if changed, err := result.RowsAffected(); err != nil || changed != 1 {
		t.Fatalf("expiry fixture matched %d rows: %v", changed, err)
	}
	if _, err := fresh.GetPlatformArtifactQualityInputContext(t.Context(), parent, nil); !errors.Is(err, ErrNotFound) {
		t.Fatal("PG expired history served before worker removed it", err)
	}
	// An unavailable optional pool must not abort independent operational writes.
	testkit.NoErr(t, testkit.Err(db.Exec(`DROP TABLE fugue_platform_quality_evidence`)))
	c.InputSnapshot.DNSSelections = quality.DNSSelections
	c.Lineage.InputSnapshotDigest, _ = platformconfig.RuntimeSnapshotDigest(c.InputSnapshot)
	runtime := platformconfig.ConfigurationRuntimeInput(c.InputSnapshot)
	c.RuntimeInput = &runtime
	c.Lineage.RuntimeInputDigest, _ = platformconfig.RuntimeSnapshotDigest(runtime)
	projected := platformconfig.QualityEvidenceInput(c.InputSnapshot)
	c.QualityInput = &projected
	c.ReleaseArtifact.Metadata[platformconfig.QualityEvidenceDigestMetadata], _ = platformconfig.RuntimeSnapshotDigest(projected)
	mustNoErr(t, s.EnsurePlatformCompilationInputsContext(t.Context(), c))
	var metrics strings.Builder
	s.WritePlatformQualityEvidenceMetrics(&metrics)
	testkit.Require(t, strings.Contains(metrics.String(), "\nfugue_platform_quality_evidence_last_run_failed 1.000000\n"), "optional failure hidden from metrics")
}
