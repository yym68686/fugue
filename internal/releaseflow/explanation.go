package releaseflow

import (
	"time"

	"fugue/internal/model"
	releasevalues "fugue/internal/releaseflow/contract"
)

// ExplainAppRelease keeps the latest operation, current runtime and selected
// policy separate. A completed operation need not own the observed release.
func ExplainAppRelease(app model.App, op model.Operation, selected releasevalues.Promoted, edge *time.Time) *model.AppReleaseExplanation {
	out := &model.AppReleaseExplanation{RequestEvidence: "unknown", Category: "insufficient_evidence"}
	if op.ID != "" && op.ID == app.Status.LastOperationID && op.TenantID == app.TenantID && op.AppID == app.ID {
		out.OperationID, out.OperationType, out.OperationStatus = op.ID, op.Type, op.Status
		out.OperationStartedAt, out.OperationCompletedAt = op.StartedAt, op.CompletedAt
		if !op.UpdatedAt.IsZero() {
			out.OperationUpdatedAt = &op.UpdatedAt
		}
	}
	o := app.ObservedStatus
	if o != nil {
		out.RuntimePhase, out.RuntimeSource, out.RuntimeReleaseID = o.Phase, o.EvidenceSource, o.ServingReleaseID
		if !o.ObservedAt.IsZero() {
			out.RuntimeObservedAt = &o.ObservedAt
		}
	}
	p, r := selected.Policy, selected.Release
	if p.AppID == app.ID && p.TenantID == app.TenantID && !p.UpdatedAt.IsZero() {
		out.TrafficMode, out.StableReleaseID, out.PolicyUpdatedAt = p.Mode, p.StableReleaseID, &p.UpdatedAt
		if selected.Serving() && r.RevisionWorkload != nil && r.RevisionWorkload.OperationID != "" {
			out.RevisionOperationID = r.RevisionWorkload.OperationID
			if edge != nil && r.PromotedAt != nil && !edge.Before(p.UpdatedAt) && !edge.Before(*r.PromotedAt) {
				out.EdgeVerifiedAt = edge
			}
		}
	}
	observed := o != nil && o.Fresh && out.RuntimeObservedAt != nil && o.Phase != "" && o.Phase != "unknown"
	switch {
	case out.OperationID != "" && (op.Status == model.OperationStatusPending || op.Status == model.OperationStatusRunning || op.Status == model.OperationStatusWaitingAgent):
		out.FirstUnmet, out.Category, out.Next = "execution", "waiting", "inspect the active operation and its next retry or completion"
		if op.WaitReason == model.WaitImageReplication || op.Status == model.OperationStatusWaitingAgent {
			out.Category = "external_dependency"
		}
	case !observed && out.OperationID != "" && (op.Status == model.OperationStatusFailed || op.Status == model.OperationStatusCanceled):
		out.FirstUnmet, out.Category, out.Next = "execution", "terminal", "inspect the last operation diagnosis independently of current readiness"
	case !observed:
		out.FirstUnmet, out.Next = "runtime", "obtain a fresh workload observation for this app"
	case len(o.InvariantViolations) > 0:
		out.FirstUnmet, out.Category, out.Next = "runtime", "inconsistent_evidence", "compare the observed workload identity and replicas with the declared app"
	case app.Spec.Replicas == 0 && o.Phase == "disabled":
		out.FirstUnmet, out.Category, out.Next = "none", "stopped", "no active deployment requested"
		out.RequestEvidence = "not_applicable"
	case o.Phase != "deployed":
		out.FirstUnmet, out.Category, out.Next = "runtime", "not_ready", "inspect workload readiness and endpoint evidence"
	case !model.AppExposesPublicService(app.Spec):
		out.FirstUnmet, out.Category, out.Next = "none", "runtime_ready", "no public service declared"
		out.RequestEvidence = "not_applicable"
	case out.PolicyUpdatedAt == nil:
		out.FirstUnmet, out.Next = "traffic_intent", "read the traffic policy and check whether it has been initialized"
	case !selected.Single():
		out.FirstUnmet, out.Next = "traffic_selection", "check the declared targets and each consumer for the current traffic mode"
	case !selected.Serving() || out.RuntimeReleaseID == "" || out.RuntimeReleaseID != out.StableReleaseID:
		out.FirstUnmet, out.Next = "release_identity", "verify which release is running for the selected target"
	case out.EdgeVerifiedAt == nil:
		out.FirstUnmet, out.Next = "edge_delivery", "check Edge acknowledgements for this release and policy timestamp"
	default:
		out.FirstUnmet, out.Next = "request", "correlate a request ID with the selected revision and application response"
	}
	return out
}
