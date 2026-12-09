package store

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/model"
	"fugue/internal/platformcontrol"
	"fugue/internal/schemamigrate"
	"fugue/internal/testkit"
)

func historyPhase(t *testing.T, s *Store) string {
	t.Helper()
	var phase string
	mustNoErr(t, s.db.QueryRow(`SELECT phase FROM fugue_platform_input_history_admission WHERE singleton`).Scan(&phase))
	return phase
}

func releaseHistoryFixturePins(t *testing.T, s *Store, pins []compilerInputPinBinding) {
	t.Helper()
	for _, pin := range pins {
		testkit.NoErr(t, testkit.Err(RunCompilerInputLocalPin(t.Context(), s.databaseURL, CompilerInputLocalPinOptions{Key: pin.Key, Digest: pin.Digest, Apply: true, Release: true, ExpectedToken: pin.Token})))
	}
}

func TestHistoryPhasePostgresCapabilityPreservesRequestsButNeverPreparationProof(t *testing.T) {
	s, roots, pins := inputActivationFixturePhase(t, 1, false)
	releaseHistoryFixturePins(t, s, pins)
	a := testkit.Must(s.GetPlatformArtifact("activation-root"))(t)
	reads := []PlatformInputReadSelection{{ArtifactID: a.ID, ContentHash: a.ContentHash}}
	testkit.Require(t, !(historyPhase(t, s) != "capability" || s.CheckPlatformInputRead(t.Context(), reads) != nil), "capability compatibility required pre-existing verified pins")
	if r, err := RunCompilerInputArchiveWriteFence(t.Context(), s.databaseURL, true, false); !errors.Is(err, ErrConflict) || r.Applied || historyPhase(t, s) != "capability" {
		t.Fatal("capability compatibility armed writer fence", r, err)
	}
	p := testkit.Must(s.prepareCompilerInputActivation(t.Context(), roots))(t)
	if _, _, err := s.prepareCompilerInputActivationPins(t.Context(), p); !errors.Is(err, ErrConflict) {
		t.Fatal("capability phase weakened explicit preparation confirmation", err)
	}
	publicationInputValidate(t, s, "activation-artifact-000")
	if _, _, _, _, err := s.ReleasePlatformArtifact("activation-artifact-000", model.PlatformArtifactReleaseRequest{ReleaseChannel: "shadow"}, testPlatformPrincipal()); err != nil {
		t.Fatal("capability publication rejected intact dependencies", err)
	}
	for _, q := range []string{`UPDATE fugue_platform_input_archive_control SET writes_fenced=true`, `UPDATE fugue_platform_input_archive_control SET writes_fenced=false,retirement_started_at=now()`} {
		testkit.NoErr(t, testkit.Err(s.db.Exec(q)))
		if err := s.CheckPlatformInputRead(t.Context(), reads); !errors.Is(err, ErrConflict) {
			t.Fatal("fenced/retired database used capability compatibility", err)
		}
	}
}

func TestHistoryPhasePostgresExistingEnforcementSurvivesNewPoolAndCannotDowngrade(t *testing.T) {
	// A historical persisted state, not a new production enabling workflow.
	s, _, pins := inputActivationFixture(t, 1)
	mustNoErr(t, schemamigrate.MigrateCompilerInputArchive(t.Context(), s.databaseURL))
	for _, q := range []string{
		`UPDATE fugue_platform_input_history_admission SET phase='capability',plan_sha256='',enforced_at=NULL`,
		`UPDATE fugue_platform_input_history_admission SET plan_sha256='` + strings.Repeat("b", 64) + `'`,
		`DELETE FROM fugue_platform_input_history_admission`,
		`TRUNCATE fugue_platform_input_history_admission`,
	} {
		testkit.WantErr(t, testkit.Err(s.db.Exec(q)), "existing enforcement was downgraded or erased", q)
	}
	db := testkit.Must(openPostgresDatabase(s.databaseURL))(t)
	defer db.Close()
	fresh := &Store{db: db, databaseURL: s.databaseURL}
	fresh.ConfigurePlatformArtifactSigning(s.platformArtifactSigningKeyring())
	a := testkit.Must(fresh.GetPlatformArtifact("activation-root"))(t)
	read := []PlatformInputReadSelection{{ArtifactID: a.ID, ContentHash: a.ContentHash}}
	mustNoErr(t, fresh.CheckPlatformInputRead(t.Context(), read))
	releaseHistoryFixturePins(t, s, pins)
	if err := fresh.CheckPlatformInputRead(t.Context(), read); !errors.Is(err, ErrConflict) {
		t.Fatal("fresh process ignored existing enforced missing pin", err)
	}
}

func TestHistoryPhasePostgresCapabilityConsumerAndTaskKeepOriginalAuthority(t *testing.T) {
	s, _, pins := inputActivationFixturePhase(t, 1, false)
	releaseHistoryFixturePins(t, s, pins)
	publicationInputValidate(t, s, "activation-artifact-000")
	_, release, _, _, err := s.ReleasePlatformArtifact("activation-artifact-000", model.PlatformArtifactReleaseRequest{ReleaseChannel: "shadow"}, testPlatformPrincipal())
	mustNoErr(t, err)
	set, claims, heartbeat := consumerInputEnvelope(t, s, release)
	testkit.NoErr(t, testkit.Err(s.CreatePlatformExpectedConsumerSet(set)), "capability consumer registration required migration pins")
	audit := bundleauth.NewKeyring("neutral-audit", "neutral-audit", "", "", nil)
	testkit.NoErr(t, testkit.Err(s.AcceptTrustedPlatformConsumerHeartbeatWithAudit(claims, set.ID, heartbeat, time.Now().UTC(), platformcontrol.PlatformConsumerHeartbeatValidationPolicy{}, audit)), "capability heartbeat required migration pins")
	before := consumerInputCounts(t, s)
	bad := claims
	bad.NodeID = "unassigned-neutral-node"
	if _, err := s.AcceptTrustedPlatformConsumerHeartbeatWithAudit(bad, set.ID, heartbeat, time.Now().UTC(), platformcontrol.PlatformConsumerHeartbeatValidationPolicy{}, audit); err == nil || before != consumerInputCounts(t, s) {
		t.Fatal("capability phase bypassed consumer ownership/cursor/audit", err)
	}
	testkit.NoErr(t, testkit.Err(s.db.Exec(`INSERT INTO fugue_node_updaters(id,status,token_prefix,token_hash,created_at,updated_at)
 VALUES('phase-updater','ready','neutral','neutral-hash',now(),now());
 INSERT INTO fugue_node_update_tasks(id,node_updater_id,task_type,payload_json,status,created_at,updated_at)
 VALUES('phase-task','phase-updater','neutral','{"artifact_id":"activation-root"}','pending',now(),now())`)))
	if _, err := s.ClaimNodeUpdateTask("phase-task", "unassigned-neutral-updater"); !errors.Is(err, ErrNotFound) {
		t.Fatal("capability phase bypassed task ownership", err)
	}
	if task, err := s.ClaimNodeUpdateTask("phase-task", "phase-updater"); err != nil || task.Status != model.NodeUpdateTaskStatusRunning {
		t.Fatal("capability task claim required migration pins", task, err)
	}
}

func TestHistoryPhasePostgresCapabilityTransactionGuardsLegacyStateAndMissingStateRefuses(t *testing.T) {
	s, roots, _ := inputActivationFixturePhase(t, 0, false)
	p, err := s.prepareOrdinaryCompilerInputProof(t.Context(), roots, nil, nil, nil, nil)
	testkit.Require(t, !(err != nil || !p.capabilityOnly || p.closure.MetadataComplete), p, err)
	// Simulate an old binary/schema owner changing state. This deliberately
	// does not recreate the removed full-history enabling implementation.
	update := func() error {
		tx, err := s.db.BeginTx(t.Context(), nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if err := setCompilerInputAdmissionTimeouts(t.Context(), tx); err != nil {
			return err
		}
		if _, err := tx.ExecContext(t.Context(), `UPDATE fugue_platform_input_history_admission
 SET phase='enforced',plan_sha256=$1,enforced_at=now() WHERE singleton AND phase='capability'`, strings.Repeat("a", 64)); err != nil {
			return err
		}
		return tx.Commit()
	}
	testkit.NoErr(t, s.withPreparedCompilerInputActivation(t.Context(), p, nil, func(context.Context, *sql.Tx) error {
		testkit.Require(t, update() != nil, "legacy update overtook in-flight compatibility admission")
		return nil
	}))
	mustNoErr(t, update())
	called := false
	if err := s.withPreparedCompilerInputActivation(t.Context(), p, nil, func(context.Context, *sql.Tx) error { called = true; return nil }); !errors.Is(err, ErrConflict) || called {
		t.Fatal("stale capability proof crossed persisted state change", err)
	}
	testkit.NoErr(t, testkit.Err(s.db.Exec(`DROP TABLE fugue_platform_input_history_admission`)))
	if p, err := s.prepareOrdinaryCompilerInputProof(t.Context(), roots, nil, nil, nil, nil); !errors.Is(err, ErrConflict) || p != nil {
		t.Fatal("missing schema was interpreted as capability compatibility", p, err)
	}
}
