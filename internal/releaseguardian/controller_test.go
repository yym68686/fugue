package releaseguardian

import (
	"context"
	"strings"
	"testing"
	"time"

	"fugue/internal/declarativerelease"
	"fugue/internal/testkit"
)

const (
	testSHA     = "1111111111111111111111111111111111111111"
	testDigest  = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	otherDigest = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

func testLayer(state HealthState, reason string, now time.Time) LayerHealth {
	return LayerHealth{State: state, Reason: reason, EvidenceDigest: testDigest, ObservedAt: now.UTC().Format(time.RFC3339Nano)}
}

func testHealth(local, dependency, route HealthState, now time.Time) HealthSnapshot {
	return HealthSnapshot{Local: testLayer(local, "local", now), Dependency: testLayer(dependency, "dependency", now), Route: testLayer(route, "route", now)}
}

func TestClassifySeparatesLocalDependencyAndRouteFailures(t *testing.T) {
	now := time.Unix(10, 0).UTC()
	tests := []struct {
		name     string
		health   HealthSnapshot
		state    ReleaseState
		rollback bool
	}{
		{"healthy", testHealth(HealthHealthy, HealthHealthy, HealthHealthy, now), StateStable, false},
		{"local", testHealth(HealthDegraded, HealthHealthy, HealthHealthy, now), StateRollbackPending, true},
		{"dependency", testHealth(HealthHealthy, HealthDegraded, HealthHealthy, now), StateDegraded, false},
		{"route", testHealth(HealthHealthy, HealthHealthy, HealthDegraded, now), StateDegraded, false},
		{"unknown", testHealth(HealthHealthy, HealthUnknown, HealthHealthy, now), StateRecoveryRequired, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			decision := Classify(testDigest, testDigest, test.health)
			testkit.Requiref(t, !(decision.State != test.state || decision.RollbackEligible != test.rollback), "decision=%+v", decision)
		})
	}
	rollout := Classify(testDigest, otherDigest, testHealth(HealthHealthy, HealthHealthy, HealthHealthy, now))
	testkit.Requiref(t, !(rollout.State != StateRolloutPending || !rollout.RolloutEligible || rollout.RollbackEligible), "rollout decision=%+v", rollout)
	waiting := Classify(testDigest, otherDigest, testHealth(HealthHealthy, HealthHealthy, HealthUnknown, now))
	testkit.Requiref(t, !(waiting.State != StateRolloutPending || waiting.RolloutEligible || waiting.RollbackEligible ||
		!strings.Contains(waiting.Reason, "waiting for complete health evidence")), "waiting decision=%+v", waiting)
	for _, test := range []struct {
		name   string
		health HealthSnapshot
		state  ReleaseState
	}{
		{"local degraded", testHealth(HealthDegraded, HealthHealthy, HealthHealthy, now), StateRecoveryRequired},
		{"dependency degraded", testHealth(HealthHealthy, HealthDegraded, HealthHealthy, now), StateDegraded},
		{"route degraded", testHealth(HealthHealthy, HealthHealthy, HealthDegraded, now), StateDegraded},
	} {
		t.Run("pending "+test.name, func(t *testing.T) {
			decision := Classify(testDigest, otherDigest, test.health)
			testkit.Requiref(t, !(decision.State != test.state || decision.RolloutEligible || decision.RollbackEligible), "decision=%+v", decision)
		})
	}
	settledInactive := Classify(testDigest, testDigest, HealthSnapshot{
		Local:      testLayer(HealthDegraded, "health daemonset/edge-worker-a rollout is incomplete desired=1 updated=1 ready=0 available=0", now),
		Dependency: testLayer(HealthHealthy, "", now), Route: testLayer(HealthHealthy, "", now),
	})
	testkit.Requiref(t, settledInactive.State == StateStable, "healthy serving LKG with inactive candidate was not settled: %+v", settledInactive)
	degradedInactive := Classify(testDigest, testDigest, HealthSnapshot{
		Local:      testLayer(HealthDegraded, "health daemonset/edge-worker-a rollout is incomplete desired=1 updated=1 ready=0 available=0", now),
		Dependency: testLayer(HealthHealthy, "", now), Route: testLayer(HealthDegraded, "public route is degraded", now),
	})
	testkit.Requiref(t, !(degradedInactive.State != StateDegraded || degradedInactive.RollbackEligible), "degraded route with inactive candidate incorrectly enabled rollback: %+v", degradedInactive)
}

type fakeStore struct {
	snapshot Snapshot
	status   ReleaseStatus
	lkgCAS   int
}

func (store *fakeStore) Load(context.Context, Key) (Snapshot, error) { return store.snapshot, nil }
func (store *fakeStore) UpdateStatus(_ context.Context, _ Snapshot, status ReleaseStatus) error {
	store.status = status
	return nil
}
func (store *fakeStore) SetDesiredToLKG(context.Context, Snapshot) error {
	store.lkgCAS++
	return nil
}

type fakeExecutor struct {
	rollouts  int
	repairs   int
	rollbacks int
	rollout   *ExecutionReceipt
	repair    *ExecutionReceipt
}

func (executor *fakeExecutor) Rollout(context.Context, Snapshot) (ExecutionReceipt, error) {
	executor.rollouts++
	if executor.rollout != nil {
		return *executor.rollout, nil
	}
	return ExecutionReceipt{Status: "verified", Reason: "rollout verified", RecordDigest: otherDigest, ReceiptDigest: testDigest}, nil
}

func (executor *fakeExecutor) Repair(_ context.Context, snapshot Snapshot) (ExecutionReceipt, error) {
	executor.repairs++
	if executor.repair != nil {
		return *executor.repair, nil
	}
	return ExecutionReceipt{Status: "verified", Reason: "stable forward repaired", RecordDigest: snapshot.Record.RecordDigest, ReceiptDigest: testDigest}, nil
}

func (executor *fakeExecutor) Rollback(context.Context, Snapshot) (ExecutionReceipt, error) {
	executor.rollbacks++
	return ExecutionReceipt{Status: "compensated", Reason: "LKG restored", RecordDigest: otherDigest, ReceiptDigest: testDigest}, nil
}

func testSnapshot(t *testing.T, health HealthSnapshot, current string) Snapshot {
	t.Helper()
	key := Key{Component: "edge-control", Group: "edge-pool-a"}
	record, err := NewReleaseRecord(key, testSHA, testDigest, testDigest, otherDigest, testDigest)
	mustNoErr(t, err)
	return Snapshot{
		Key: key, Record: record,
		Desired:             DesiredRelease{APIVersion: APIVersion, Kind: DesiredReleaseKind, Component: key.Component, Group: key.Group, RecordDigest: record.RecordDigest, Generation: 1},
		CurrentRecordDigest: current, LastSuccessfulLKG: otherDigest, Health: health, StatusResourceVersion: "1",
		Bundle:                 ExecutionBundle{Prepared: declarativerelease.ExecutionPlan{Component: key.Component}},
		LKGMonitorRecordDigest: testDigest, Managed: true,
	}
}

func TestShadowNeverExecutesProductionMutation(t *testing.T) {
	now := time.Unix(20, 0).UTC()
	store := &fakeStore{snapshot: testSnapshot(t, testHealth(HealthDegraded, HealthHealthy, HealthDegraded, now), "")}
	executor := &fakeExecutor{}
	controller, err := NewController(ModeShadow, store, executor)
	mustNoErr(t, err)
	controller.now = func() time.Time { return now }
	mustNoErr(t, controller.Reconcile(context.Background(), store.snapshot.Key))
	testkit.Requiref(t, !(executor.rollouts != 0 || executor.rollbacks != 0), "shadow mutations rollout=%d rollback=%d", executor.rollouts, executor.rollbacks)
	testkit.Requiref(t, !(store.status.State != StateRecoveryRequired || !strings.HasPrefix(store.status.Reason, "shadow: ")), "status=%+v", store.status)
}

func TestWriteModeReconcilesUnprovenLKGBeforeRetryingCandidate(t *testing.T) {
	now := time.Unix(25, 0).UTC()
	snapshot := testSnapshot(t, testHealth(HealthHealthy, HealthHealthy, HealthHealthy, now), otherDigest)
	previous, err := (ReleaseStatus{
		Component: snapshot.Key.Component, Group: snapshot.Key.Group, State: StateRecoveryRequired,
		CurrentRecordDigest: otherDigest, TargetRecordDigest: snapshot.Record.RecordDigest,
		LastSuccessfulLKG: otherDigest, Health: snapshot.Health, Reason: "lkg-unproven: service probe failed",
		RolloutReceiptDigest: testDigest, ObservedAt: now.Format(time.RFC3339Nano),
	}).Seal()
	mustNoErr(t, err)
	snapshot.PreviousStatus = &previous
	store := &fakeStore{snapshot: snapshot}
	executor := &fakeExecutor{}
	controller, err := NewController(ModeWrite, store, executor)
	mustNoErr(t, err)
	controller.now = func() time.Time { return now }
	mustNoErr(t, controller.Reconcile(context.Background(), snapshot.Key))
	testkit.Requiref(t, !(executor.rollouts != 0 || executor.rollbacks != 0 || store.lkgCAS != 1 || store.status.State != StateLKGStable ||
		store.status.CurrentRecordDigest != otherDigest || store.status.TargetRecordDigest != otherDigest ||
		store.status.RolloutReceiptDigest != testDigest), "executor=%+v store=%+v status=%+v", executor, store, store.status)
}

func TestWriteModeRollsOutExactDegradedPredecessorRepair(t *testing.T) {
	now := time.Unix(23, 0).UTC()
	snapshot := testSnapshot(t, testHealth(HealthHealthy, HealthHealthy, HealthDegraded, now), otherDigest)
	snapshot.Bundle.Prepared = declarativerelease.ExecutionPlan{
		Component: snapshot.Key.Component, ConfigSHA: snapshot.Record.ConfigSHA, DegradedPredecessor: true,
		Forward: declarativerelease.TargetIdentity{ConfigSHA: snapshot.Record.ConfigSHA},
	}
	store := &fakeStore{snapshot: snapshot}
	executor := &fakeExecutor{}
	controller, err := NewController(ModeWrite, store, executor)
	mustNoErr(t, err)
	controller.now = func() time.Time { return now }
	mustNoErr(t, controller.Reconcile(context.Background(), snapshot.Key))
	testkit.Requiref(t, !(executor.rollouts != 1 || executor.rollbacks != 0 || store.lkgCAS != 0 ||
		store.status.State != StateVerifying || store.status.CurrentRecordDigest != snapshot.Record.RecordDigest), "degraded predecessor repair was not rolled out: executor=%+v store=%+v status=%+v", executor, store, store.status)
}

func TestWriteModeAllowsControlledDegradedEdgeRouteRecovery(t *testing.T) {
	now := time.Unix(23, 0).UTC()
	snapshot := testSnapshot(t, testHealth(HealthDegraded, HealthHealthy, HealthDegraded, now), otherDigest)
	snapshot.Desired.RecordDigest = snapshot.Record.RecordDigest
	snapshot.Bundle.Prepared = declarativerelease.ExecutionPlan{
		Component: snapshot.Key.Component, ConfigSHA: snapshot.Record.ConfigSHA, DegradedPredecessor: true, DegradedRoute: true,
		Forward: declarativerelease.TargetIdentity{ConfigSHA: snapshot.Record.ConfigSHA},
	}
	snapshot.Bundle.Release = declarativerelease.PlanRelease{
		SupersedesFailedConfigSHA: strings.Repeat("f", 40),
		Transition:                &declarativerelease.Transition{Type: "edge-group-ab", EdgeGroupAB: &declarativerelease.EdgeGroupABTransition{GroupID: "edge-group-country-de"}},
	}
	store := &fakeStore{snapshot: snapshot}
	executor := &fakeExecutor{}
	controller, err := NewController(ModeWrite, store, executor)
	mustNoErr(t, err)
	controller.now = func() time.Time { return now }
	mustNoErr(t, controller.Reconcile(context.Background(), snapshot.Key))
	testkit.Requiref(t, !(executor.rollouts != 1 || executor.rollbacks != 0 || store.status.State != StateVerifying), "controlled route recovery was not admitted: executor=%+v status=%+v", executor, store.status)
}

func TestWriteModeStopsAfterKnownRolloutTerminalBeforeRollbackDecision(t *testing.T) {
	now := time.Unix(23, 0).UTC()
	snapshot := testSnapshot(t, testHealth(HealthHealthy, HealthHealthy, HealthHealthy, now), otherDigest)
	executor := &fakeExecutor{rollout: &ExecutionReceipt{
		Status: "failed-no-write", Reason: "forward-apply-rejected-before-commit", RecordDigest: otherDigest, ReceiptDigest: testDigest,
	}}
	store := &fakeStore{snapshot: snapshot}
	controller, err := NewController(ModeWrite, store, executor)
	mustNoErr(t, err)
	controller.now = func() time.Time { return now }
	mustNoErr(t, controller.Reconcile(context.Background(), snapshot.Key))
	testkit.Requiref(t, !(executor.rollouts != 1 || executor.rollbacks != 0 || store.lkgCAS != 1 || store.status.State != StateLKGStable ||
		store.status.TargetRecordDigest != snapshot.Record.LKGRecordDigest), "known rollout terminal was followed by an invalid rollback: executor=%+v store=%+v status=%+v", executor, store, store.status)
}

func TestDegradedPredecessorRolloutRequiresExactRecordBindings(t *testing.T) {
	now := time.Unix(23, 0).UTC()
	exact := testSnapshot(t, testHealth(HealthHealthy, HealthHealthy, HealthDegraded, now), otherDigest)
	exact.Bundle.Prepared = declarativerelease.ExecutionPlan{
		Component: exact.Key.Component, ConfigSHA: exact.Record.ConfigSHA, DegradedPredecessor: true,
		Forward: declarativerelease.TargetIdentity{ConfigSHA: exact.Record.ConfigSHA},
	}
	testkit.Require(t, degradedPredecessorRolloutEligible(exact), "exact degraded predecessor repair was rejected")
	for name, mutate := range map[string]func(*Snapshot){
		"component": func(snapshot *Snapshot) { snapshot.Bundle.Prepared.Component = "other" },
		"config":    func(snapshot *Snapshot) { snapshot.Bundle.Prepared.ConfigSHA = strings.Repeat("2", 40) },
		"forward":   func(snapshot *Snapshot) { snapshot.Bundle.Prepared.Forward.ConfigSHA = strings.Repeat("2", 40) },
		"desired":   func(snapshot *Snapshot) { snapshot.Desired.RecordDigest = testDigest },
		"current":   func(snapshot *Snapshot) { snapshot.CurrentRecordDigest = testDigest },
		"lkg":       func(snapshot *Snapshot) { snapshot.LastSuccessfulLKG = testDigest },
	} {
		t.Run(name, func(t *testing.T) {
			candidate := exact
			mutate(&candidate)
			testkit.Require(t, !degradedPredecessorRolloutEligible(candidate), "identity-drifted degraded predecessor repair was accepted")
		})
	}
}

func TestWriteModeKeepsVerifiedRolloutPendingUntilTargetCanaryArrives(t *testing.T) {
	now := time.Unix(24, 0).UTC()
	snapshot := testSnapshot(t, testHealth(HealthHealthy, HealthHealthy, HealthUnknown, now), "")
	snapshot.CurrentRecordDigest = snapshot.Record.RecordDigest
	previous, err := (ReleaseStatus{
		Component: snapshot.Key.Component, Group: snapshot.Key.Group, State: StateVerifying,
		CurrentRecordDigest: snapshot.Record.RecordDigest, TargetRecordDigest: snapshot.Record.RecordDigest,
		LastSuccessfulLKG: snapshot.LastSuccessfulLKG, Health: snapshot.Health, Reason: "rollout verified",
		RolloutReceiptDigest: testDigest, ObservedAt: now.Format(time.RFC3339Nano),
	}).Seal()
	mustNoErr(t, err)
	snapshot.PreviousStatus = &previous
	store := &fakeStore{snapshot: snapshot}
	executor := &fakeExecutor{}
	controller, err := NewController(ModeWrite, store, executor)
	mustNoErr(t, err)
	controller.now = func() time.Time { return now }
	mustNoErr(t, controller.Reconcile(context.Background(), snapshot.Key))
	testkit.Requiref(t, !(executor.rollouts != 0 || executor.repairs != 0 || executor.rollbacks != 0 || store.status.State != StateVerifying ||
		store.status.RolloutReceiptDigest != testDigest || !strings.Contains(store.status.Reason, "target-bound route evidence")), "executor=%+v status=%+v", executor, store.status)

	snapshot.PreviousStatus = &store.status
	snapshot.Health.Route = testLayer(HealthHealthy, "", now)
	store.snapshot = snapshot
	mustNoErr(t, controller.Reconcile(context.Background(), snapshot.Key))
	testkit.Requiref(t, !(store.status.State != StateStable || executor.rollouts != 0 || executor.rollbacks != 0), "healthy target did not converge: executor=%+v status=%+v", executor, store.status)
}

func TestWriteModeDoesNotTreatUnrelatedUnknownRouteAsVerification(t *testing.T) {
	now := time.Unix(24, 0).UTC()
	snapshot := testSnapshot(t, testHealth(HealthHealthy, HealthHealthy, HealthUnknown, now), "")
	snapshot.CurrentRecordDigest = snapshot.Record.RecordDigest
	store := &fakeStore{snapshot: snapshot}
	executor := &fakeExecutor{}
	controller, _ := NewController(ModeWrite, store, executor)
	controller.now = func() time.Time { return now }
	mustNoErr(t, controller.Reconcile(context.Background(), snapshot.Key))
	testkit.Requiref(t, store.status.State == StateRecoveryRequired, "unbound unknown route was accepted: %+v", store.status)
}

func TestWriteModeFencesUnprovenLKGUntilFreshHealth(t *testing.T) {
	now := time.Unix(26, 0).UTC()
	snapshot := testSnapshot(t, testHealth(HealthDegraded, HealthHealthy, HealthHealthy, now), otherDigest)
	previous, err := (ReleaseStatus{
		Component: snapshot.Key.Component, Group: snapshot.Key.Group, State: StateRecoveryRequired,
		CurrentRecordDigest: otherDigest, TargetRecordDigest: snapshot.Record.RecordDigest,
		LastSuccessfulLKG: otherDigest, Health: snapshot.Health, Reason: "lkg-unproven",
		RolloutReceiptDigest: testDigest, ObservedAt: now.Format(time.RFC3339Nano),
	}).Seal()
	mustNoErr(t, err)
	snapshot.PreviousStatus = &previous
	store := &fakeStore{snapshot: snapshot}
	executor := &fakeExecutor{}
	controller, err := NewController(ModeWrite, store, executor)
	mustNoErr(t, err)
	controller.now = func() time.Time { return now }
	mustNoErr(t, controller.Reconcile(context.Background(), snapshot.Key))
	testkit.Requiref(t, !(executor.rollouts != 0 || executor.rollbacks != 0 || store.lkgCAS != 0 || store.status.State != StateRecoveryRequired ||
		!strings.HasPrefix(store.status.Reason, "lkg-unproven: ") || !strings.Contains(store.status.Reason, "fenced")), "executor=%+v store=%+v status=%+v", executor, store, store.status)
	snapshot.PreviousStatus = &store.status
	store.snapshot = snapshot
	mustNoErr(t, controller.Reconcile(context.Background(), snapshot.Key))
	testkit.Requiref(t, !(executor.rollouts != 0 || executor.rollbacks != 0 || store.lkgCAS != 0 || store.status.State != StateRecoveryRequired), "second reconcile retried the fenced candidate: executor=%+v store=%+v status=%+v", executor, store, store.status)
}

func TestWriteModeRetriesRecoveredImmutablePredecessorOnce(t *testing.T) {
	now := time.Unix(27, 0).UTC()
	snapshot := testSnapshot(t, testHealth(HealthDegraded, HealthHealthy, HealthHealthy, now), otherDigest)
	snapshot.Health.Local.Reason = "health DaemonSet/edge-worker-a release identity differs from the stable record"
	snapshot.Bundle.Prepared.DegradedPredecessor = true
	snapshot.Bundle.Prepared.Component = snapshot.Key.Component
	snapshot.Bundle.Prepared.ConfigSHA = snapshot.Record.ConfigSHA
	snapshot.Bundle.Prepared.Forward.ConfigSHA = snapshot.Record.ConfigSHA
	previous, err := (ReleaseStatus{
		Component: snapshot.Key.Component, Group: snapshot.Key.Group, State: StateRecoveryRequired,
		CurrentRecordDigest: otherDigest, TargetRecordDigest: snapshot.Record.RecordDigest,
		LastSuccessfulLKG: otherDigest, Health: snapshot.Health, Reason: "lkg-unproven: failed candidate is fenced",
		RolloutReceiptDigest: testDigest, ObservedAt: now.Format(time.RFC3339Nano),
	}).Seal()
	mustNoErr(t, err)
	snapshot.PreviousStatus = &previous
	store := &fakeStore{snapshot: snapshot}
	executor := &fakeExecutor{rollout: &ExecutionReceipt{
		Status: "recovery-required", Reason: "retry still blocked", RecordDigest: otherDigest, ReceiptDigest: testDigest,
	}}
	controller, err := NewController(ModeWrite, store, executor)
	mustNoErr(t, err)
	controller.now = func() time.Time { return now }
	mustNoErr(t, controller.Reconcile(context.Background(), snapshot.Key))
	testkit.Requiref(t, !(executor.rollouts != 1 || store.status.State != StateRecoveryRequired || store.status.RecoveryRetryCount != 1), "recovered predecessor retry was not bounded: executor=%+v status=%+v", executor, store.status)

	snapshot.PreviousStatus = &store.status
	store.snapshot = snapshot
	mustNoErr(t, controller.Reconcile(context.Background(), snapshot.Key))
	testkit.Requiref(t, !(executor.rollouts != 1 || store.status.State != StateRecoveryRequired || store.status.RecoveryRetryCount != 1 ||
		!strings.Contains(store.status.Reason, "fenced")), "second recovered predecessor retry was not fenced: executor=%+v status=%+v", executor, store.status)
}

func TestWriteModeRestoresFencedLKGWhenCandidateRolloutIsIncomplete(t *testing.T) {
	now := time.Unix(28, 0).UTC()
	snapshot := testSnapshot(t, testHealth(HealthDegraded, HealthHealthy, HealthHealthy, now), otherDigest)
	snapshot.Health.Local.Reason = "health daemonset/edge-worker-a rollout is incomplete desired=1 updated=1 ready=0 available=0 generation=7 observed=7"
	previous, err := (ReleaseStatus{
		Component: snapshot.Key.Component, Group: snapshot.Key.Group, State: StateRecoveryRequired,
		CurrentRecordDigest: otherDigest, TargetRecordDigest: snapshot.Record.RecordDigest,
		LastSuccessfulLKG: otherDigest, Health: snapshot.Health, Reason: "rollout result is unknown: stale execution plan",
		ObservedAt: now.Format(time.RFC3339Nano),
	}).Seal()
	mustNoErr(t, err)
	snapshot.PreviousStatus = &previous
	store := &fakeStore{snapshot: snapshot}
	executor := &fakeExecutor{}
	controller, err := NewController(ModeWrite, store, executor)
	mustNoErr(t, err)
	controller.now = func() time.Time { return now }
	mustNoErr(t, controller.Reconcile(context.Background(), snapshot.Key))
	testkit.Requiref(t, !(executor.rollbacks != 1 || store.lkgCAS != 1 || store.status.State != StateLKGStable ||
		store.status.TargetRecordDigest != snapshot.CurrentRecordDigest), "executor=%+v store=%+v status=%+v", executor, store, store.status)
}

func TestWriteModeRollsBackOnlyLocalFailure(t *testing.T) {
	now := time.Unix(30, 0).UTC()
	snapshot := testSnapshot(t, testHealth(HealthDegraded, HealthHealthy, HealthHealthy, now), "")
	snapshot.CurrentRecordDigest = snapshot.Record.RecordDigest
	store := &fakeStore{snapshot: snapshot}
	executor := &fakeExecutor{}
	controller, err := NewController(ModeWrite, store, executor)
	mustNoErr(t, err)
	controller.now = func() time.Time { return now }
	mustNoErr(t, controller.Reconcile(context.Background(), snapshot.Key))
	testkit.Requiref(t, !(executor.rollouts != 0 || executor.rollbacks != 1 || store.status.State != StateLKGStable || store.status.RollbackReceiptDigest != testDigest), "executor=%+v status=%+v", executor, store.status)
}

func TestWriteModeRepairsCurrentStableRecordInsteadOfWalkingItsOlderLKG(t *testing.T) {
	now := time.Unix(35, 0).UTC()
	snapshot := testSnapshot(t, testHealth(HealthDegraded, HealthHealthy, HealthHealthy, now), "")
	snapshot.Health.Local.Reason = "Deployment release identity differs from the stable record"
	snapshot.CurrentRecordDigest = snapshot.Record.RecordDigest
	snapshot.LastSuccessfulLKG = snapshot.Record.RecordDigest
	store := &fakeStore{snapshot: snapshot}
	executor := &fakeExecutor{}
	controller, err := NewController(ModeWrite, store, executor)
	mustNoErr(t, err)
	controller.now = func() time.Time { return now }
	mustNoErr(t, controller.Reconcile(context.Background(), snapshot.Key))
	testkit.Requiref(t, !(executor.repairs != 1 || executor.rollbacks != 0 || store.lkgCAS != 0 || store.status.State != StateStable ||
		store.status.CurrentRecordDigest != snapshot.Record.RecordDigest || store.status.TargetRecordDigest != snapshot.Record.RecordDigest), "executor=%+v store=%+v status=%+v", executor, store, store.status)
}

func TestStableSecondaryIdentityDriftRepairsOnlyExactCurrentRecord(t *testing.T) {
	for _, reason := range []string{"health DaemonSet/edge-worker-a release identity differs from the stable record", "health Deployment/worker-b release identity differs from the stable record"} {
		now := time.Now().UTC()
		snapshot := testSnapshot(t, testHealth(HealthDegraded, HealthHealthy, HealthHealthy, now), "")
		snapshot.Health.Local.Reason = reason
		snapshot.CurrentRecordDigest, snapshot.LastSuccessfulLKG = snapshot.Record.RecordDigest, snapshot.Record.RecordDigest
		store, executor := &fakeStore{snapshot: snapshot}, &fakeExecutor{}
		controller, err := NewController(ModeWrite, store, executor)
		mustNoErr(t, err)
		controller.now = func() time.Time { return now }
		mustNoErr(t, controller.Reconcile(context.Background(), snapshot.Key))
		testkit.Require(t, !(executor.repairs != 1 || executor.rollbacks != 0 || store.lkgCAS != 0 || store.status.State != StateStable), "secondary workload drift walked an older LKG", reason, executor, store.status)
	}
	for _, reason := range []string{"health DaemonSet/worker runtime failed", "health Other/worker release identity differs from the stable record", "health DaemonSet/worker release identity differs from the stable record; unknown", "health DaemonSet/ release identity differs from the stable record"} {
		testkit.Require(t, !stableIdentityDrift(reason), "unrelated degradation admitted as identity repair", reason)
	}
}

func TestWriteModeRollsBackAStableRecordWithRuntimeFailure(t *testing.T) {
	now := time.Unix(36, 0).UTC()
	snapshot := testSnapshot(t, testHealth(HealthDegraded, HealthHealthy, HealthHealthy, now), "")
	snapshot.Health.Local.Reason = "workload container restarted or lacks immutable image identity"
	snapshot.CurrentRecordDigest = snapshot.Record.RecordDigest
	snapshot.LastSuccessfulLKG = snapshot.Record.RecordDigest
	store := &fakeStore{snapshot: snapshot}
	executor := &fakeExecutor{}
	controller, err := NewController(ModeWrite, store, executor)
	mustNoErr(t, err)
	controller.now = func() time.Time { return now }
	mustNoErr(t, controller.Reconcile(context.Background(), snapshot.Key))
	testkit.Requiref(t, !(executor.repairs != 0 || executor.rollbacks != 1 || store.lkgCAS != 1 || store.status.State != StateLKGStable), "executor=%+v store=%+v status=%+v", executor, store, store.status)
}

func TestWriteModeRecordsAnExactButDegradedLKGAsCurrentRecoveryState(t *testing.T) {
	now := time.Unix(37, 0).UTC()
	snapshot := testSnapshot(t, testHealth(HealthDegraded, HealthHealthy, HealthHealthy, now), "")
	snapshot.Health.Local.Reason = "Deployment release identity differs from the stable record"
	snapshot.CurrentRecordDigest = snapshot.Record.RecordDigest
	snapshot.LastSuccessfulLKG = snapshot.Record.RecordDigest
	store := &fakeStore{snapshot: snapshot}
	executor := &fakeExecutor{repair: &ExecutionReceipt{
		Status: "recovery-required", Reason: "continuous-repair-lkg-unproven",
		RecordDigest: snapshot.Record.LKGRecordDigest, ReceiptDigest: testDigest,
	}}
	controller, err := NewController(ModeWrite, store, executor)
	mustNoErr(t, err)
	controller.now = func() time.Time { return now }
	mustNoErr(t, controller.Reconcile(context.Background(), snapshot.Key))
	testkit.Requiref(t, !(executor.repairs != 1 || store.lkgCAS != 1 || store.status.State != StateRecoveryRequired ||
		store.status.CurrentRecordDigest != snapshot.Record.LKGRecordDigest || store.status.TargetRecordDigest != snapshot.Record.LKGRecordDigest), "executor=%+v store=%+v status=%+v", executor, store, store.status)
}

func TestDependencyFailureCannotRollbackHealthyComponent(t *testing.T) {
	now := time.Unix(40, 0).UTC()
	snapshot := testSnapshot(t, testHealth(HealthHealthy, HealthDegraded, HealthHealthy, now), "")
	snapshot.CurrentRecordDigest = snapshot.Record.RecordDigest
	store := &fakeStore{snapshot: snapshot}
	executor := &fakeExecutor{}
	controller, err := NewController(ModeWrite, store, executor)
	mustNoErr(t, err)
	controller.now = func() time.Time { return now }
	mustNoErr(t, controller.Reconcile(context.Background(), snapshot.Key))
	testkit.Requiref(t, !(executor.rollbacks != 0 || store.status.State != StateDegraded), "executor=%+v status=%+v", executor, store.status)
}
