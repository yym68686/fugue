package releaseguardian

import (
	"context"
	"errors"
	"fugue/internal/declarativerelease"
	"fugue/internal/testkit"
	"testing"
	"time"
)

func interruptedCommitSnapshot(t *testing.T, now time.Time) Snapshot {
	s := testSnapshot(t, testHealth(HealthDegraded, HealthHealthy, HealthHealthy, now), otherDigest)
	s.Health.Local.Workload = WorkloadFault{Kind: "DaemonSet", Name: "front", Role: primary, Code: identityMismatch, ConfigSHA: testSHA}
	s.Bundle.Prepared.ConfigSHA = s.Record.ConfigSHA
	s.Bundle.Release = declarativerelease.PlanRelease{Workload: declarativerelease.Workload{Kind: "DaemonSet", Name: "front"}, ComponentID: s.Key.Component, Delivery: &declarativerelease.Delivery{Writer: "guardian", Group: s.Key.Group}, Transition: &declarativerelease.Transition{Type: "edge-group-ab", EdgeGroupAB: &declarativerelease.EdgeGroupABTransition{GroupID: "group-a"}}}
	s.PreviousStatus = &ReleaseStatus{Fence: LocalFence, Health: s.Health, Component: s.Key.Component, Group: s.Key.Group, State: StateRecoveryRequired, CurrentRecordDigest: s.CurrentRecordDigest, TargetRecordDigest: s.Desired.RecordDigest, LastSuccessfulLKG: s.LastSuccessfulLKG, Reason: "desired rollout is fenced because the current component is degraded; local=DaemonSet release identity differs from the stable record"}
	return s
}

func interruptedDeploymentSnapshot(t *testing.T, now time.Time) Snapshot {
	s := interruptedCommitSnapshot(t, now)
	s.Bundle.Release.Transition = nil
	s.Bundle.Release.Workload = declarativerelease.Workload{APIVersion: "apps/v1", Kind: "Deployment", Name: "service", RolloutMode: "rolling"}
	s.Bundle.Release.ExpectedPreviousPresent = true
	s.Bundle.Prepared.Prewrite = declarativerelease.Observation{Present: true, UID: "deployment-uid", Generation: 4}
	s.Bundle.Prepared.LKG.Present = true
	s.Health.Local.Workload.Kind, s.Health.Local.Workload.Name = "Deployment", "service"
	s.PreviousStatus.Health = s.Health
	s.PreviousStatus.Reason = Classify(s.CurrentRecordDigest, s.Desired.RecordDigest, s.Health).Reason
	return s
}

func TestInterruptedDeploymentRecoveryIsLimitedToExactFailedRollingSuccessor(t *testing.T) {
	now := time.Now().UTC()
	testkit.Require(t, CommittedMonitorRecoveryEligible(interruptedDeploymentSnapshot(t, now)), "exact interrupted rolling Deployment could not enter read-only recovery")
	for name, change := range map[string]func(*Snapshot){
		"nonrolling":       func(s *Snapshot) { s.Bundle.Release.Workload.RolloutMode = "recreate" },
		"first install":    func(s *Snapshot) { s.Bundle.Prepared.LKG.Present = false },
		"missing UID":      func(s *Snapshot) { s.Bundle.Prepared.Prewrite.UID = "" },
		"already adopted":  func(s *Snapshot) { s.CurrentRecordDigest = s.Record.RecordDigest },
		"already healthy":  func(s *Snapshot) { s.Health.Local.State = HealthHealthy },
		"degraded intent":  func(s *Snapshot) { s.Bundle.Prepared.DegradedPredecessor = true },
		"route unknown":    func(s *Snapshot) { s.Health.Route.State = HealthUnknown },
		"changed plan":     func(s *Snapshot) { s.Bundle.Prepared.ConfigSHA = "other" },
		"other LKG":        func(s *Snapshot) { s.PreviousStatus.LastSuccessfulLKG = s.Record.RecordDigest },
		"rollback receipt": func(s *Snapshot) { s.PreviousStatus.RollbackReceiptDigest = testDigest },
		"rollout receipt":  func(s *Snapshot) { s.PreviousStatus.RolloutReceiptDigest = testDigest },
	} {
		t.Run(name, func(t *testing.T) {
			s := interruptedDeploymentSnapshot(t, now)
			change(&s)
			testkit.Require(t, !CommittedMonitorRecoveryEligible(s), "unproven Deployment admitted to recovery")
		})
	}
}

func TestCommittedRecoveryRequiresExactCandidateAndHealthyServingLayers(t *testing.T) {
	now := time.Now().UTC()
	testkit.Require(t, CommittedMonitorRecoveryEligible(interruptedCommitSnapshot(t, now)), "interrupted publication cannot be reconciled")
	for name, change := range map[string]func(*Snapshot){
		"unmanaged":               func(s *Snapshot) { s.Managed = false },
		"missing candidate":       func(s *Snapshot) { s.DesiredRecordMissing = true },
		"different desired":       func(s *Snapshot) { s.Desired.RecordDigest = otherDigest },
		"different predecessor":   func(s *Snapshot) { s.CurrentRecordDigest = testDigest },
		"changed LKG":             func(s *Snapshot) { s.LastSuccessfulLKG = testDigest },
		"changed bundle":          func(s *Snapshot) { s.Bundle.Prepared.ConfigSHA = "other" },
		"wrong writer":            func(s *Snapshot) { s.Bundle.Release.Delivery.Writer = "direct" },
		"no transition":           func(s *Snapshot) { s.Bundle.Release.Transition = nil },
		"missing status":          func(s *Snapshot) { s.PreviousStatus = nil },
		"foreign status":          func(s *Snapshot) { s.PreviousStatus.Group = "foreign" },
		"different failed target": func(s *Snapshot) { s.PreviousStatus.TargetRecordDigest = otherDigest },
		"receipt exists":          func(s *Snapshot) { s.PreviousStatus.RolloutReceiptDigest = testDigest },
		"rollback exists":         func(s *Snapshot) { s.PreviousStatus.RollbackReceiptDigest = testDigest },
		"unrelated failure":       func(s *Snapshot) { s.PreviousStatus.Fence = "" },
		"route degraded":          func(s *Snapshot) { s.Health.Route.State = HealthDegraded },
		"dependency unknown":      func(s *Snapshot) { s.Health.Dependency.State = HealthUnknown },
		"wrong local code":        func(s *Snapshot) { s.Health.Local.Workload.Code = runtimeFailure },
	} {
		t.Run(name, func(t *testing.T) {
			s := interruptedCommitSnapshot(t, now)
			change(&s)
			testkit.Require(t, !CommittedMonitorRecoveryEligible(s), "unproven recovery admitted")
		})
	}
}

type committedRecoveryExecutor struct {
	fakeExecutor
	calls  int
	result ExecutionReceipt
	err    error
}

func (e *committedRecoveryExecutor) AdoptCommitted(context.Context, Snapshot) (ExecutionReceipt, error) {
	e.calls++
	return e.result, e.err
}

func TestInterruptedCommitRecoveryNeverRollsOrOverwritesFreshMetadata(t *testing.T) {
	for _, scenario := range []string{"verified", "read failure", "invalid receipt", "shadow"} {
		t.Run(scenario, func(t *testing.T) {
			now := time.Now().UTC()
			s := interruptedCommitSnapshot(t, now)
			store := &fakeStore{snapshot: s}
			exec := &committedRecoveryExecutor{result: ExecutionReceipt{Status: "verified", RecordDigest: s.Record.RecordDigest, ReceiptDigest: testDigest}}
			mode := ModeWrite
			switch scenario {
			case "read failure":
				exec.err = errors.New("current authority unavailable")
			case "invalid receipt":
				exec.result.RecordDigest = otherDigest
			case "shadow":
				mode = ModeShadow
			}
			controller, err := NewController(mode, store, exec)
			mustNoErr(t, err)
			defer controller.queue.ShutDown()
			controller.now = func() time.Time { return now }
			err = controller.Reconcile(context.Background(), s.Key)
			testkit.Require(t, !(exec.rollouts != 0 || exec.repairs != 0 || exec.rollbacks != 0 || store.lkgCAS != 0), "metadata recovery mutated traffic")
			if scenario == "shadow" {
				testkit.Require(t, exec.calls == 0, "shadow attempted recovery")
				return
			}
			testkit.Require(t, !(exec.calls != 1 || store.status.State != ""), "recovery overwrote metadata using stale snapshot")
			testkit.Requiref(t, (err == nil) == (scenario == "verified"), "wrong recovery result: %v", err)
			testkit.Require(t, !(scenario == "verified" && controller.queue.Len() != 1), "did not schedule fresh status read")
		})
	}
}

func TestCommittedRecoveryResumesExactVerifiedMonitorBeforeDesiredCAS(t *testing.T) {
	now := time.Now().UTC()
	key := Key{Component: "edge-control-de", Group: "de"}
	data, _, artifact, _ := guardianStableFixture(t, key, now)
	canonical, _, err := canonicalStableReleaseRecord(key, data)
	mustNoErr(t, err)
	files := map[string][]byte{}
	for _, name := range executionFileNames {
		files[name] = []byte(data[name])
	}
	plan, _, prepared, _, _, _, err := decodeStableRecord(data)
	mustNoErr(t, err)
	release, _ := releaseForComponent(plan, key.Component)
	bundle := ExecutionBundle{Prepared: prepared, Files: files, Release: release}
	bundle.Release.Delivery = &declarativerelease.Delivery{Writer: "guardian", Group: key.Group}
	bundle.Release.Transition = &declarativerelease.Transition{Type: "edge-group-ab", EdgeGroupAB: &declarativerelease.EdgeGroupABTransition{GroupID: "group-a"}}
	record := testkit.Must(NewReleaseRecord(key, bundle.Prepared.ConfigSHA, artifact.TopDigest, bundle.Prepared.Forward.ManifestDigest, otherDigest, canonical.HealthContractDigest))(t)
	s := Snapshot{Key: key, Managed: true, Record: record, Bundle: bundle, CurrentMonitorData: data, CurrentRecordDigest: canonical.RecordDigest, LastSuccessfulLKG: canonical.RecordDigest, Desired: DesiredRelease{Component: key.Component, Group: key.Group, RecordDigest: record.RecordDigest}, Health: testHealth(HealthHealthy, HealthHealthy, HealthHealthy, now)}
	testkit.Require(t, CommittedMonitorRecoveryEligible(s), "exact persisted monitor cannot finish Desired CAS")
	s.CurrentRecordDigest = record.RecordDigest
	s.LastSuccessfulLKG = record.RecordDigest
	testkit.Require(t, !CommittedMonitorRecoveryEligible(s), "verified published candidate attempted redundant recovery")
	s.Record = canonical
	s.Desired.RecordDigest = canonical.RecordDigest
	s.CurrentRecordDigest = canonical.RecordDigest
	s.LastSuccessfulLKG = canonical.RecordDigest
	testkit.Require(t, !CommittedMonitorRecoveryEligible(s), "settled canonical record attempted recovery again")
	s.Record = record
	s.Desired.RecordDigest = record.RecordDigest
	s.CurrentRecordDigest = record.RecordDigest
	s.LastSuccessfulLKG = record.RecordDigest
	s.Bundle.Files["forward.json"] = []byte(`{}`)
	testkit.Require(t, !CommittedMonitorRecoveryEligible(s), "different execution accepted")
}
