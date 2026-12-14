package releaseguardian

import (
	"context"
	"testing"
	"time"

	"fugue/internal/declarativerelease"
	"fugue/internal/testkit"
)

func TestDecisionFactsBoundToStatusAndIndependentOfProse(t *testing.T) {
	now := time.Now().UTC()
	s := interruptedDeploymentSnapshot(t, now)
	s.PreviousStatus.ObservedAt = now.Format(time.RFC3339Nano)
	s.PreviousStatus.Reason = "任意说明"
	s.PreviousStatus.Health.Local.Reason = "different"
	status := testkit.Must(s.PreviousStatus.Seal())(t)
	raw := testkit.Must(declarativerelease.CanonicalJSON(status))(t)
	data := map[string]string{"status.json": string(raw), decisionKey: testkit.Must(status.decisionData())(t)}
	var decoded ReleaseStatus
	mustNoErr(t, readStatus(data, &decoded))
	mustNoErr(t, decoded.Validate(now))
	s.PreviousStatus = &decoded
	if !CommittedMonitorRecoveryEligible(s) {
		t.Fatal("presentation changed the recovery decision")
	}
	// The strict legacy decoder still validates the original wire document.
	var legacy ReleaseStatus
	mustNoErr(t, decodeStrict(raw, &legacy))
	mustNoErr(t, legacy.Validate(now))
	for _, field := range []string{"workload", "fence"} {
		facts := status.decisionFacts()
		facts.StatusDigest = status.StatusDigest
		if field == "workload" {
			facts.Local.Name = "foreign"
		} else {
			facts.Fence = RolloutUnknown
		}
		data[decisionKey] = string(testkit.Must(declarativerelease.CanonicalJSON(facts))(t))
		if readStatus(data, &decoded) == nil {
			t.Fatalf("accepted substituted %s", field)
		}
	}
	data[decisionKey] = testkit.Must(status.decisionData())(t)
	status.Reason = "changed"
	status = testkit.Must(status.Seal())(t)
	data["status.json"] = string(testkit.Must(declarativerelease.CanonicalJSON(status))(t))
	if readStatus(data, &decoded) == nil {
		t.Fatal("stale decision accepted for another status")
	}
	delete(data, decisionKey)
	mustNoErr(t, readStatus(data, &decoded))
	if CommittedMonitorRecoveryEligible(s) {
		t.Fatal("legacy evidence granted recovery")
	}
	s.Health = testHealth(HealthHealthy, HealthHealthy, HealthHealthy, now)
	store, executor := &fakeStore{snapshot: s}, &fakeExecutor{}
	controller := testkit.Must(NewController(ModeWrite, store, executor))(t)
	if err := controller.Reconcile(context.Background(), s.Key); err == nil || executor.rollouts != 0 || executor.rollbacks != 0 || store.lkgCAS != 0 {
		t.Fatal("unresolved legacy attempt retried")
	}
}

func TestMissingWorkloadFactsNeverAuthorizeRollback(t *testing.T) {
	h := testHealth(HealthDegraded, HealthHealthy, HealthHealthy, time.Now())
	h.Local.Workload = WorkloadFault{}
	for _, reason := range []string{"Deployment release identity differs from the stable record", "rollout is incomplete desired=1", "anything"} {
		h.Local.Reason = reason
		d := Classify(testDigest, testDigest, h)
		if d.RollbackEligible || d.RepairEligible || d.State != StateRecoveryRequired {
			t.Fatalf("missing evidence admitted: %+v", d)
		}
	}
}
