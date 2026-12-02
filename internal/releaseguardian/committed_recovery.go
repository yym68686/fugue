package releaseguardian

import (
	"bytes"
	"strings"

	"fugue/internal/declarativerelease"
)

const interruptedDeploymentIdentity = "Deployment release identity differs from the stable record"

// SupportsCommittedDeploymentRecovery restricts metadata recovery to an existing
// rolling Deployment with no additional transition or degraded-write authority.
func SupportsCommittedDeploymentRecovery(r declarativerelease.PlanRelease, p declarativerelease.ExecutionPlan) bool {
	return r.Transition == nil && r.Workload.APIVersion == "apps/v1" && r.Workload.Kind == "Deployment" &&
		r.Workload.RolloutMode == "rolling" && r.Workload.NodeParticipation == "" && len(r.RuntimeResourcesFromForward) == 0 &&
		r.ExpectedPreviousPresent && p.LKG.Present && p.Prewrite.Present && p.Prewrite.UID != "" && p.Prewrite.Generation > 0 &&
		!p.AlreadyConverged && !p.DegradedPredecessor && !p.DegradedRoute
}

// CommittedMonitorRecoveryEligible permits a read-only forward reconciliation,
// never a rollout or rollback. Only the exact published candidate can proceed;
// the executor must prove the image, manifest, health and immutable predecessor
// under the component Lease (plus serving authority for Edge A/B).
func CommittedMonitorRecoveryEligible(s Snapshot) bool {
	p := s.PreviousStatus
	r := s.Bundle.Release
	if !s.Managed || s.DesiredRecordMissing || s.Record.Validate() != nil || s.Key != s.Record.Key() ||
		s.Desired.Key() != s.Key || s.Desired.RecordDigest != s.Record.RecordDigest || s.CurrentRecordDigest == s.Desired.RecordDigest ||
		s.LastSuccessfulLKG != s.CurrentRecordDigest || s.Bundle.Prepared.ConfigSHA != s.Record.ConfigSHA || s.Bundle.Prepared.Component != s.Key.Component ||
		r.ComponentID != s.Key.Component || r.Delivery == nil || r.Delivery.Writer != "guardian" || r.Delivery.Group != s.Key.Group ||
		s.Health.Dependency.State != HealthHealthy || s.Health.Route.State != HealthHealthy {
		return false
	}
	if SupportsCommittedDeploymentRecovery(r, s.Bundle.Prepared) {
		return s.Record.LKGRecordDigest == s.CurrentRecordDigest && p != nil &&
			interruptedDeploymentStatus(*p, s.Desired) && p.CurrentRecordDigest == s.CurrentRecordDigest &&
			s.Health.Local.State == HealthDegraded && s.Health.Local.Reason == interruptedDeploymentIdentity
	}
	if r.Transition == nil || r.Transition.Type != "edge-group-ab" || r.Transition.EdgeGroupAB == nil {
		return false
	}
	// Resume the second metadata CAS if an earlier recovery persisted the exact
	// verified monitor but lost its DesiredRelease acknowledgement.
	if s.Health.Local.State == HealthHealthy && committedMonitorMatchesCandidate(s) {
		return true
	}
	return s.Record.LKGRecordDigest == s.CurrentRecordDigest && p != nil && p.Key() == s.Key && p.State == StateRecoveryRequired &&
		p.CurrentRecordDigest == s.CurrentRecordDigest && p.TargetRecordDigest == s.Desired.RecordDigest && p.LastSuccessfulLKG == s.CurrentRecordDigest &&
		p.RolloutReceiptDigest == "" && p.RollbackReceiptDigest == "" &&
		p.Reason == "desired rollout is fenced because the current component is degraded; local=DaemonSet release identity differs from the stable record" &&
		s.Health.Local.State == HealthDegraded && s.Health.Local.Reason == "DaemonSet release identity differs from the stable record"
}

func interruptedDeploymentStatus(status ReleaseStatus, target DesiredRelease) bool {
	return status.Key() == target.Key() && status.State == StateRecoveryRequired &&
		status.TargetRecordDigest == target.RecordDigest && status.CurrentRecordDigest != status.TargetRecordDigest &&
		status.LastSuccessfulLKG == status.CurrentRecordDigest && status.RolloutReceiptDigest == "" && status.RollbackReceiptDigest == "" &&
		status.Reason == "desired rollout is fenced because the current component is degraded; local="+interruptedDeploymentIdentity &&
		status.Health.Local.State == HealthDegraded && status.Health.Local.Reason == interruptedDeploymentIdentity &&
		status.Health.Dependency.State == HealthHealthy && status.Health.Route.State == HealthHealthy
}

func committedMonitorMatchesCandidate(s Snapshot) bool {
	canonical, monitor, err := canonicalStableReleaseRecord(s.Key, s.CurrentMonitorData)
	if err != nil || canonical.RecordDigest == s.Desired.RecordDigest || (s.CurrentRecordDigest != canonical.RecordDigest && s.CurrentRecordDigest != s.Record.RecordDigest) || !SameCommittedReleaseTarget(s.Record, canonical) || monitor.ExecutionPlanDigest != s.Bundle.Prepared.PlanDigest {
		return false
	}
	for _, name := range executionFileNames {
		if len(bytes.TrimSpace(s.Bundle.Files[name])) == 0 || strings.TrimSpace(s.CurrentMonitorData[name]) != string(bytes.TrimSpace(s.Bundle.Files[name])) {
			return false
		}
	}
	return true
}
