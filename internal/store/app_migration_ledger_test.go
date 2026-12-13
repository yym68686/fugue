package store

import (
	"errors"
	"fugue/internal/model"
	"fugue/internal/operationqueue"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/testkit"
	"testing"
	"time"
)

func migrationLedgerFixture(t *testing.T) (*Store, model.App, model.Operation, model.Runtime) {
	t.Helper()
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "migration-ledger")
	project := mustCreateProject(t, s, tenant.ID, "project", "")
	app, err := s.CreateApp(tenant.ID, project.ID, "app", "", model.AppSpec{Image: "registry.example/app:v1", Ports: []int{8080}, Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID})
	mustNoErr(t, err)
	target, _, err := s.CreateRuntime(tenant.ID, "target", model.RuntimeTypeExternalOwned, "", nil)
	mustNoErr(t, err)
	desired := app.Spec
	desired.RuntimeID = target.ID
	op, err := s.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeMigrate, AppID: app.ID, TargetRuntimeID: target.ID, DesiredSpec: &desired, RequestedByType: model.ActorTypeAPIKey, RequestedByID: "key_test"})
	testkit.Requiref(t, err == nil, "create migration: %v (workspace=%t persistent_storage=%t failover=%t target=%s type=%s)", err, desired.Workspace != nil, desired.PersistentStorage != nil, desired.Failover != nil, target.ID, target.Type)
	return s, app, op, target
}

func TestMigrationOperationCreatesNinetyDayLedgerAndFailsClosed(t *testing.T) {
	s, app, op, target := migrationLedgerFixture(t)
	initial, found, err := s.LatestAppMigrationLedger(op.ID)
	testkit.Requiref(t, !(err != nil || !found), "latest migration ledger: found=%v err=%v", found, err)
	testkit.Requiref(t, !(initial.CutoverStatus != model.AppMigrationCutoverPending || !initial.OldArtifactsProtected || initial.OldRuntimeID != app.Spec.RuntimeID || initial.NewRuntimeID != target.ID), "unexpected initial ledger: %+v", initial)
	testkit.Requiref(t, !initial.RetainUntil.Before(initial.CreatedAt.Add(90*24*time.Hour)), "ledger retention is shorter than 90 days: %+v", initial)
	claimed, found, err := queuetest.Claim(s.OperationQueue(), operationqueue.ForegroundActivate)
	testkit.Requiref(t, !(err != nil || !found || claimed.ID != op.ID), "claim migration: found=%v op=%+v err=%v", found, claimed, err)
	if _, err := s.CompleteAgentOperation(op.ID, target.ID, "", "migrated"); !errors.Is(err, errMigrationCutoverEvidenceMissing) {
		t.Fatalf("completion without verified evidence = %v, want fail-closed", err)
	}
}

func TestVerifiedMigrationLedgerAllowsCompletion(t *testing.T) {
	s, app, op, target := migrationLedgerFixture(t)
	claimed, found, err := queuetest.Claim(s.OperationQueue(), operationqueue.ForegroundActivate)
	testkit.Requiref(t, !(err != nil || !found || claimed.ID != op.ID), "claim migration: found=%v op=%+v err=%v", found, claimed, err)
	ready := true
	physical := 1
	verified, err := s.RecordAppMigrationLedger(model.AppMigrationLedger{
		TenantID: op.TenantID, ProjectID: app.ProjectID, AppID: app.ID, OperationID: op.ID,
		OldRuntimeID: op.SourceRuntimeID, NewRuntimeID: target.ID,
		OldClusterID: "cluster-old", NewClusterID: "cluster-new",
		ImageRef: app.Spec.Image, ImageReplicationStatus: model.AppMigrationEvidenceVerified,
		RuntimeObjectStatus: model.AppMigrationEvidenceVerified,
		EndpointRequired:    true, EndpointStatus: model.AppMigrationEvidenceReady, EndpointReady: &ready,
		PhysicalReplicas: &physical, DesiredReplicas: 1, Generation: 2, ObservedGeneration: 2,
		CutoverStatus: model.AppMigrationCutoverVerified, OldArtifactsProtected: true,
	})
	mustNoErr(t, err)
	mustNoErr(t, ValidateAppMigrationCutover(verified))
	completed, err := s.CompleteAgentOperation(op.ID, target.ID, "", "migrated")
	testkit.Requiref(t, !(err != nil || completed.Status != model.OperationStatusCompleted), "complete verified migration: op=%+v err=%v", completed, err)
}

func TestMigrationArtifactsStayProtectedUntilVerifiedCutover(t *testing.T) {
	s, app, op, target := migrationLedgerFixture(t)
	blocked, reason, err := s.MigrationArtifactsRetirementBlocked(app.ID)
	testkit.Requiref(t, !(err != nil || !blocked || reason == ""), "pending migration must protect artifacts: blocked=%v reason=%q err=%v", blocked, reason, err)
	mustNoErr(t, s.RecordMigrationArtifactRetirementBlocked(app.ID, "target endpoint not ready"))
	latest, found, err := s.LatestAppMigrationLedger(op.ID)
	testkit.Requiref(t, !(err != nil || !found || latest.CutoverStatus != model.AppMigrationCutoverBlocked || latest.FailureReason != "target endpoint not ready"), "expected blocked ledger event, got found=%v ledger=%+v err=%v", found, latest, err)
	mustNoErr(t, s.RecordMigrationArtifactRetirementBlocked(app.ID, "distributed image retention blocked: target endpoint not ready"))
	latest, found, err = s.LatestAppMigrationLedger(op.ID)
	testkit.Requiref(t, !(err != nil || !found || latest.FailureReason != "target endpoint not ready"), "repeat cleanup must not rewrite the blocked authority: found=%v ledger=%+v err=%v", found, latest, err)
	blocked, reason, err = s.MigrationArtifactsRetirementBlocked(app.ID)
	testkit.Requiref(t, !(err != nil || !blocked || reason != "target endpoint not ready"), "normalized blocked gate mismatch: blocked=%v reason=%q err=%v", blocked, reason, err)
	ready := true
	physical := 1
	testkit.NoErr(t, testkit.Err(s.RecordAppMigrationLedger(model.AppMigrationLedger{TenantID: op.TenantID, ProjectID: app.ProjectID, AppID: app.ID, OperationID: op.ID, OldRuntimeID: op.SourceRuntimeID, NewRuntimeID: target.ID, OldClusterID: "old", NewClusterID: "new", ImageReplicationStatus: model.AppMigrationEvidenceVerified, RuntimeObjectStatus: model.AppMigrationEvidenceVerified, EndpointRequired: true, EndpointStatus: model.AppMigrationEvidenceReady, EndpointReady: &ready, PhysicalReplicas: &physical, DesiredReplicas: 1, Generation: 1, ObservedGeneration: 1, CutoverStatus: model.AppMigrationCutoverVerified, OldArtifactsProtected: true})), "record verified cutover")
	claimed, found, err := queuetest.Claim(s.OperationQueue(), operationqueue.ForegroundActivate)
	testkit.Requiref(t, !(err != nil || !found || claimed.ID != op.ID), "claim migration for cutover completion: found=%v op=%+v err=%v", found, claimed, err)
	if completed, completeErr := s.CompleteAgentOperation(op.ID, target.ID, "", "migrated"); completeErr != nil || completed.Status != model.OperationStatusCompleted {
		t.Fatalf("complete migration before releasing artifacts: op=%+v err=%v", completed, completeErr)
	}
	blocked, reason, err = s.MigrationArtifactsRetirementBlocked(app.ID)
	testkit.Requiref(t, !(err != nil || blocked || reason != ""), "verified migration must release retirement gate: blocked=%v reason=%q err=%v", blocked, reason, err)
}

func TestMigrationArtifactRetirementGatesMatchPerAppDecision(t *testing.T) {
	t.Parallel()
	s, app, op, target := migrationLedgerFixture(t)
	gates := testkit.Must(s.MigrationArtifactRetirementGates())(t)
	if gate, ok := gates[app.ID]; !ok || !gate.Blocked || gate.Reason == "" {
		t.Fatalf("pending migration missing from gate snapshot: %+v", gates)
	}
	ready := true
	physical := 1
	testkit.NoErr(t, testkit.Err(s.RecordAppMigrationLedger(model.AppMigrationLedger{TenantID: op.TenantID, ProjectID: app.ProjectID, AppID: app.ID, OperationID: op.ID, OldRuntimeID: op.SourceRuntimeID, NewRuntimeID: target.ID, OldClusterID: "old", NewClusterID: "new", ImageReplicationStatus: model.AppMigrationEvidenceVerified, RuntimeObjectStatus: model.AppMigrationEvidenceVerified, EndpointRequired: true, EndpointStatus: model.AppMigrationEvidenceReady, EndpointReady: &ready, PhysicalReplicas: &physical, DesiredReplicas: 1, Generation: 1, ObservedGeneration: 1, CutoverStatus: model.AppMigrationCutoverVerified, OldArtifactsProtected: true})), "record verified migration ledger")
	if claimed, found, err := queuetest.Claim(s.OperationQueue(), operationqueue.ForegroundActivate); err != nil || !found || claimed.ID != op.ID {
		t.Fatalf("claim migration: found=%v operation=%+v err=%v", found, claimed, err)
	}
	testkit.NoErr(t, testkit.Err(s.CompleteAgentOperation(op.ID, target.ID, "", "migrated")), "complete verified migration")
	gates = testkit.Must(s.MigrationArtifactRetirementGates())(t)
	if gate, blocked := gates[app.ID]; blocked {
		t.Fatalf("verified completed migration remained blocked: %+v", gate)
	}
}

func TestCompletedMigrationRetirementGateAcceptsHistoricalVerifiedEvidence(t *testing.T) {
	s, app, op, target := migrationLedgerFixture(t)
	ready := true
	physical := 1
	verified, err := s.RecordAppMigrationLedger(model.AppMigrationLedger{
		TenantID: op.TenantID, ProjectID: app.ProjectID, AppID: app.ID, OperationID: op.ID,
		OldRuntimeID: op.SourceRuntimeID, NewRuntimeID: target.ID, OldClusterID: "old", NewClusterID: "new",
		ImageReplicationStatus: model.AppMigrationEvidenceVerified,
		RuntimeObjectStatus:    model.AppMigrationEvidenceVerified,
		EndpointStatus:         model.AppMigrationEvidenceNotApplicable,
		EndpointReady:          &ready, PhysicalReplicas: &physical, DesiredReplicas: 1,
		Generation: 1, ObservedGeneration: 1, CutoverStatus: model.AppMigrationCutoverVerified,
		OldArtifactsProtected: true, ObservedAt: time.Now().UTC(),
	})
	mustNoErr(t, err)
	if claimed, found, claimErr := queuetest.Claim(s.OperationQueue(), operationqueue.ForegroundActivate); claimErr != nil || !found || claimed.ID != op.ID {
		t.Fatalf("claim migration: found=%v op=%+v err=%v", found, claimed, claimErr)
	}
	testkit.NoErr(t, testkit.Err(s.CompleteAgentOperation(op.ID, target.ID, "", "migrated")), "complete migration")
	// A later immutable audit snapshot may be old by the time a cleanup sweep
	// runs. Retirement must re-check its structure, but not require a new K8s
	// observation after the operation already completed.
	historical := verified
	historical.ID = ""
	historical.CutoverStatus = model.AppMigrationCutoverCompleted
	historical.ObservedAt = time.Now().UTC().Add(-2 * time.Hour)
	historical.UpdatedAt = time.Now().UTC()
	testkit.NoErr(t, testkit.Err(s.RecordAppMigrationLedger(historical)), "record historical completed ledger")
	blocked, reason, err := s.MigrationArtifactsRetirementBlocked(app.ID)
	testkit.Requiref(t, !(err != nil || blocked || reason != ""), "completed historical ledger must release retirement gate: blocked=%v reason=%q err=%v", blocked, reason, err)
}

func TestMigrationLedgerInternalReaderDoesNotUseDiagnosticPageLimit(t *testing.T) {
	filter := normalizeOperationEvidenceFilter(model.OperationEvidenceFilter{Types: []string{model.OperationEvidenceTypeMigrationStarted, model.OperationEvidenceTypeMigrationCompleted, model.OperationEvidenceTypeMigrationFailed}, IncludeMigrationLedger: true, Limit: unboundedMigrationEvidenceLimit})
	testkit.Requiref(t, filter.Limit == unboundedMigrationEvidenceLimit, "migration ledger reader was silently capped at the diagnostic page limit: %+v", filter)
	ordinary := normalizeOperationEvidenceFilter(model.OperationEvidenceFilter{Types: []string{model.OperationEvidenceTypeRolloutProgress}, Limit: unboundedMigrationEvidenceLimit})
	testkit.Requiref(t, ordinary.Limit == defaultOperationEvidenceLimit, "unbounded reads must remain restricted to migration ledgers: %+v", ordinary)
}

func TestMigrationLedgerArchiveSurvivesTenantPurge(t *testing.T) {
	t.Parallel()
	s, app, op, _ := migrationLedgerFixture(t)
	before, found, err := s.LatestAppMigrationLedger(op.ID)
	testkit.Requiref(t, !(err != nil || !found), "read migration ledger before tenant purge: found=%v ledger=%+v err=%v", found, before, err)
	testkit.NoErr(t, testkit.Err(s.DeleteTenant(app.TenantID)), "delete tenant")
	after, found, err := s.LatestAppMigrationLedger(op.ID)
	testkit.Requiref(t, !(err != nil || !found), "migration ledger was cascaded with tenant data: found=%v ledger=%+v err=%v", found, after, err)
	testkit.Requiref(t, !(after.ID != before.ID || after.AppID != app.ID || after.OperationID != op.ID), "archived migration ledger changed across tenant purge: before=%+v after=%+v", before, after)
	testkit.Requiref(t, !after.RetainUntil.Before(after.CreatedAt.Add(90*24*time.Hour)), "archived ledger retention is shorter than 90 days: %+v", after)
	blocked, reason, err := s.MigrationArtifactsRetirementBlocked(app.ID)
	testkit.Requiref(t, !(err != nil || !blocked || reason == ""), "purged parent records must keep archived migration artifacts protected: blocked=%v reason=%q err=%v", blocked, reason, err)
}

func TestMigrationCutoverGateRejectsMissingOrStaleEvidence(t *testing.T) {
	now := time.Now().UTC()
	base := model.AppMigrationLedger{
		AppID:                  "app",
		OperationID:            "op",
		AssociatedOperationID:  "op",
		NewRuntimeID:           "runtime-new",
		OldClusterID:           "cluster-old",
		NewClusterID:           "cluster-new",
		ImageReplicationStatus: model.AppMigrationEvidenceVerified,
		RuntimeObjectStatus:    model.AppMigrationEvidenceVerified,
		EndpointStatus:         model.AppMigrationEvidenceNotApplicable,
		PhysicalReplicas:       intPointer(1),
		DesiredReplicas:        1,
		Generation:             2,
		ObservedGeneration:     2,
		CutoverStatus:          model.AppMigrationCutoverVerified,
		OldArtifactsProtected:  true,
		OperatorType:           "controller",
		OperatorID:             "controller-1",
		EvidenceSource:         model.OperationEvidenceSourceKubernetesAPI,
		ObservedAt:             now,
	}
	mustNoErr(t, ValidateAppMigrationCutover(base))
	missingTimestamp := base
	missingTimestamp.ObservedAt = time.Time{}
	testkit.Require(t, ValidateAppMigrationCutover(missingTimestamp) != nil, "missing observation timestamp must fail closed")
	stale := base
	stale.ObservedAt = now.Add(-16 * time.Minute)
	testkit.Require(t, ValidateAppMigrationCutover(stale) != nil, "stale migration evidence must fail closed")
}

func intPointer(value int) *int { return &value }
