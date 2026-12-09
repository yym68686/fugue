package store

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"fugue/internal/bundleauth"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformsafety"
	"fugue/internal/testkit"
)

func TestConfigurationRuntimeRetentionStillProtectsOriginalProvenancePostgres(t *testing.T) {
	db, address, _ := hotInventoryTestDatabase(t)
	compiled, err := platformconfig.Compile(platformconfig.CompileRequest{
		Intent: platformconfig.PlatformIntent{Generation: "intent"}, Policy: platformconfig.PolicySnapshot{Generation: "policy", RuntimeInputMode: platformconfig.RuntimeInputConfigurationV1},
		RuntimeSnapshot: platformconfig.RuntimeSnapshot{Facts: map[string]any{"audit": "original"}},
	})
	mustNoErr(t, err)
	// Retention must resolve the original compiler sources as well as the
	// independently stored runtime input. A source absent from the ledger is
	// an incomplete inventory, even when both snapshots are present.
	for _, source := range []model.PlatformArtifact{compiled.IntentArtifact, compiled.PolicyArtifact} {
		source := testkit.Must(normalizePlatformArtifactForStore(source))(t)
		content, _ := json.Marshal(source.Content)
		metadata, _ := json.Marshal(source.Metadata)
		testkit.NoErr(t, testkit.Err(db.Exec(`INSERT INTO fugue_platform_artifacts(id,artifact_kind,scope_key,generation,status,content_hash,content_json,metadata_json,created_at,updated_at)
 VALUES($1,$2,$3,$4,'validated',$5,$6,$7,now(),now())`, source.ID, source.ArtifactKind, source.ScopeKey, source.Generation, source.ContentHash, content, metadata)))
	}
	a, err := normalizePlatformArtifactForStore(compiled.RouteArtifact)
	mustNoErr(t, err)
	content, _ := json.Marshal(a.Content)
	metadata, _ := json.Marshal(a.Metadata)
	testkit.NoErr(t, testkit.Err(db.Exec(`INSERT INTO fugue_platform_artifacts(id,artifact_kind,scope_key,generation,status,content_hash,content_json,metadata_json,created_at,updated_at)
 VALUES($1,$2,$3,$4,'validated',$5,$6,$7,now(),now())`, a.ID, a.ArtifactKind, a.ScopeKey, a.Generation, a.ContentHash, content, metadata)))
	testkit.NoErr(t, testkit.Err(db.Exec(`INSERT INTO fugue_platform_lkg_snapshots(id,artifact_id,artifact_kind,scope_key,generation,content_hash,expires_at,created_at,updated_at)
 VALUES('runtime-lkg',$1,$2,$3,$4,$5,now()+interval '1 day',now(),now())`, a.ID, a.ArtifactKind, a.ScopeKey, a.Generation, a.ContentHash)))
	for _, snapshot := range []platformconfig.RuntimeSnapshot{compiled.InputSnapshot, *compiled.RuntimeInput} {
		digest := testkit.Must(platformconfig.RuntimeSnapshotDigest(snapshot))(t)
		raw, _ := json.Marshal(snapshot)
		testkit.NoErr(t, testkit.Err(db.Exec(`INSERT INTO fugue_platform_input_manifests(content_hash,format,size_bytes,chunk_size,chunk_count,storage_location,created_at)
 VALUES($1,$2,$3,262144,1,'hot',now())`, digest, inputFormatV1, len(raw))))
		testkit.NoErr(t, testkit.Err(db.Exec(`INSERT INTO fugue_platform_input_hot_chunks(content_hash,ordinal,chunk_hash,data) VALUES($1,0,$1,$2)`, digest, raw)))
	}
	report, err := RunCompilerInputRetentionInventory(t.Context(), address)
	testkit.Require(t, !(err != nil || !report.UniverseComplete || report.Totals["H"].Inputs != 2 || report.Totals["D"].Inputs != 0 || report.ExecutionAuthorized), "operational independence released original provenance protection", report, err)
	testkit.NoErr(t, testkit.Err(db.Exec(`DELETE FROM fugue_platform_artifacts WHERE artifact_kind=$1 AND generation=$2`, model.PlatformArtifactKindPlatformIntent, compiled.IntentArtifact.Generation)))
	report, err = RunCompilerInputRetentionInventory(t.Context(), address)
	testkit.Require(t, !(err == nil || report.UniverseComplete || report.ClassificationComplete || len(report.Entries) != 0 || report.ExecutionAuthorized), "missing original compiler source was treated as disposable or a complete inventory", report, err)
}

func TestConfigurationRuntimeUsesSeparatedPGWithoutOriginalChunks(t *testing.T) {
	s := separatedTestStore(t)
	keys := bundleauth.NewKeyring("synthetic-runtime-pg-key", "runtime", "", "", nil)
	s.ConfigurePlatformArtifactSigning(keys)
	compiled := testkit.Must(platformconfig.Compile(platformconfig.CompileRequest{
		Intent: platformconfig.PlatformIntent{Generation: "intent"}, Policy: platformconfig.PolicySnapshot{Generation: "policy", RuntimeInputMode: platformconfig.RuntimeInputConfigurationV1},
		RuntimeSnapshot: platformconfig.RuntimeSnapshot{Facts: map[string]any{"original": strings.Repeat("audit", 10000)}},
	}))(t)
	// Never persist the old snapshot. This is local storage/read-path coverage,
	// not a representative confidential recovery or full business E2E proof.
	mustNoErr(t, s.EnsurePlatformCompilerInput(*compiled.RuntimeInput, compiled.Lineage.RuntimeInputDigest))
	parent := testkit.Must(normalizePlatformArtifactForStore(compiled.ReleaseArtifact))(t)
	parent.GenerationSequence = 1
	parent = testkit.Must(platformsafety.SignPlatformArtifact(parent, keys))(t)
	fresh := &Store{db: s.db, databaseURL: s.databaseURL, dbReady: true}
	fresh.ConfigurePlatformArtifactSigning(keys)
	if _, err := fresh.GetPlatformCompilerInput(compiled.Lineage.InputSnapshotDigest); !errors.Is(err, ErrNotFound) {
		t.Fatal("original unexpectedly exists", err)
	}
	if got, err := fresh.GetPlatformArtifactRuntimeInput(parent); err != nil || got.Facts != nil {
		t.Fatal("separated PG cold read required original", err)
	}
}
