package automationshadow

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"fugue/internal/bundleauth"
	"fugue/internal/model"
	"fugue/internal/platformsafety"
	"fugue/internal/store"
	"fugue/internal/testpostgres"
)

//go:embed gate_policy.sql
var gateSchema string

func TestPostgresShadowGateRejectsStaleProjection(t *testing.T) {
	ctx := t.Context()
	dsn := testpostgres.Database(t, "")
	state := store.New(dsn)
	t.Cleanup(func() { _ = state.Close() })
	keys := bundleauth.NewKeyring("automation-shadow-gate-fixture", "gate-test", "", "", nil)
	state.ConfigurePlatformArtifactSigning(keys)
	if err := state.BootstrapSchema(); err != nil {
		t.Fatal(err)
	}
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
	exec(gateSchema)
	name := fmt.Sprintf("fugue_shadow_gate_%d", os.Getpid())
	role := pgx.Identifier{name}.Sanitize()
	exec("CREATE ROLE " + role)
	defer exec("DROP OWNED BY " + role + "; DROP ROLE " + role)
	db, err := sql.Open("pgx", dsn+"&role="+name)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	exec("GRANT USAGE ON SCHEMA fugue_automation_shadow TO " + role +
		"; GRANT EXECUTE ON FUNCTION fugue_automation_shadow.read_gate_policy_v1() TO " + role)

	assertMode := func(want string) {
		t.Helper()
		policy, err := ReadPostgresShadowGate(ctx, db)
		if policy.ID != "automation.app-restart" || policy.Mode != want || err != nil {
			t.Fatalf("gate mode = %q, want %q: %v", policy.Mode, want, err)
		}
	}
	assertUnavailable := func() {
		t.Helper()
		if _, err := ReadPostgresShadowGate(ctx, db); !errors.Is(err, errShadowGateUnavailable) {
			t.Fatalf("expected unavailable gate, got %v", err)
		}
	}
	assertUnavailable()
	if err := state.RefreshAutomationShadowGate(ctx); err != nil {
		t.Fatal(err)
	}
	assertMode(model.GatePolicyModeShadow)

	artifact, err := state.CreatePlatformArtifact(model.PlatformArtifact{
		ArtifactKind: model.PlatformArtifactKindGatePolicyRegistry,
		Scope:        model.PlatformArtifactScope{ScopeType: "global"},
		Generation:   "shadow-gate-test",
		Content: map[string]any{
			"policies": []any{map[string]any{"id": "automation.app-restart", "mode": "enforced"}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	artifact, err = state.ValidatePlatformArtifact(artifact.ID, []model.PlatformArtifactValidationResult{{Name: "gate", Pass: true}})
	if err != nil {
		t.Fatal(err)
	}
	insertShadowGateSnapshot(t, ctx, admin, keys, artifact)
	assertUnavailable()
	if err := state.RefreshAutomationShadowGate(ctx); err != nil {
		t.Fatal(err)
	}
	assertMode(model.GatePolicyModeEnforced)
	t.Setenv("FUGUE_GATE_AUTOMATION_APP_RESTART_MODE", model.GatePolicyModeDisabled)
	assertMode(model.GatePolicyModeDisabled)
	t.Setenv("FUGUE_GATE_AUTOMATION_APP_RESTART_MODE", "")

	for _, query := range []string{
		"SELECT * FROM public.fugue_platform_lkg_snapshots",
		"SELECT fugue_automation_shadow.gate_policy_source_v1()",
		"UPDATE fugue_automation_shadow.gate_policy_v1 SET valid_until = now()",
	} {
		if _, err := db.ExecContext(ctx, query); err == nil {
			t.Fatalf("worker could execute %s", query)
		}
	}
	exec("UPDATE public.fugue_platform_lkg_snapshots SET snapshot_provenance_json = '{}'")
	assertUnavailable()
	if err := state.RefreshAutomationShadowGate(ctx); err != nil {
		t.Fatal(err)
	}
	assertMode(model.GatePolicyModeShadow)
	exec("UPDATE fugue_automation_shadow.gate_policy_v1 SET valid_until = now() - interval '1 second'")
	assertUnavailable()
}

func insertShadowGateSnapshot(t *testing.T, ctx context.Context, db *sql.DB, keys bundleauth.Keyring, artifact model.PlatformArtifact) {
	t.Helper()
	now := time.Now().UTC()
	lkg, err := platformsafety.SignPlatformLKGSnapshot(model.PlatformLKGSnapshot{
		ID: "lkg-gate-test", ArtifactID: artifact.ID, ArtifactKind: artifact.ArtifactKind,
		Scope: artifact.Scope, ScopeKey: artifact.ScopeKey, SchemaVersion: artifact.SchemaVersion,
		Generation: artifact.Generation, GenerationSequence: artifact.GenerationSequence,
		ContentHash: artifact.ContentHash, ArtifactProvenance: artifact.Provenance,
		VerifiedByReleaseID: "release-gate-test", VerificationEvidenceHash: "sha256:" + strings.Repeat("a", 64),
		CreatedAt: now, UpdatedAt: now, ExpiresAt: now.Add(time.Minute),
	}, keys)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(lkg)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.ExecContext(ctx, `
INSERT INTO public.fugue_platform_lkg_snapshots
    (id, artifact_id, artifact_kind, scope_key, scope_json, schema_version, generation, generation_sequence,
     content_hash, artifact_provenance_json, verified_by_release_id, verification_evidence_hash,
     snapshot_provenance_json, expires_at, created_at, updated_at)
SELECT id, artifact_id, artifact_kind, scope_key, scope, schema_version, generation, generation_sequence,
    content_hash, artifact_provenance, verified_by_release_id, verification_evidence_hash,
    snapshot_provenance, expires_at, created_at, updated_at
FROM jsonb_to_record($1::jsonb) AS lkg(
    id text, artifact_id text, artifact_kind text, scope_key text, scope jsonb, schema_version text,
    generation text, generation_sequence bigint, content_hash text, artifact_provenance jsonb,
    verified_by_release_id text, verification_evidence_hash text, snapshot_provenance jsonb,
    expires_at timestamptz, created_at timestamptz, updated_at timestamptz)`, raw)
	if err != nil {
		t.Fatal(err)
	}
}
