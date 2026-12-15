package platformconfig

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"fugue/internal/model"
)

const ManagedServingHandoffsFact = "managed_serving_handoffs"
const ManagedHandoffReleaseReason = "release deployment image or current generation is not ready"
const ManagedHandoffEndpointsReason = "release service-owned endpoint Pods are not ready"
const ManagedHandoffPreviousCohortPrefix = "release Service still selects a ready previous cohort: "
const ManagedHandoffOriginReason = "runtime invariant violation: current_image_mismatch"

// This is provenance for retaining an exact signed old route, NOT readiness of
// the new workload. API admission verifies it against durable business state and
// the current verified full source before signing any consumer artifact.
type ManagedServingHandoff struct {
	TenantID    string `json:"tenant_id"`
	AppID       string `json:"app_id"`
	ReleaseID   string `json:"release_id"`
	OperationID string `json:"operation_id"`
}

func (h ManagedServingHandoff) MatchesPendingRelease(r ReleaseObservation) bool {
	return r.ID == h.ReleaseID && r.AppID == h.AppID && r.TenantID == h.TenantID &&
		r.Status == model.EdgeRouteStatusUnavailable && r.HandoffReason().Pending()
}

type ReleaseStatusCode string

const (
	DeploymentPending  ReleaseStatusCode = "deployment_pending"
	EndpointsPending   ReleaseStatusCode = "endpoints_pending"
	PreviousCohort     ReleaseStatusCode = "previous_cohort"
	ReleaseUnavailable ReleaseStatusCode = "release_unavailable"
)

func (code ReleaseStatusCode) Pending() bool {
	switch code {
	case DeploymentPending, EndpointsPending, PreviousCohort:
		return true
	}
	return false
}

// HandoffReason decodes snapshots captured before status_code. New facts
// always carry a code for unavailable releases. A future code never grants
// a hold through its presentation text.
func (r ReleaseObservation) HandoffReason() ReleaseStatusCode {
	if r.Status != model.EdgeRouteStatusUnavailable {
		return ""
	}
	if r.StatusCode != "" {
		return r.StatusCode
	}
	switch r.StatusReason {
	case ManagedHandoffReleaseReason:
		return DeploymentPending
	case ManagedHandoffEndpointsReason:
		return EndpointsPending
	}
	const oldCohort = ManagedHandoffPreviousCohortPrefix + "release endpoint identity differs: field=pod_release_key"
	if r.StatusReason == oldCohort || strings.HasPrefix(r.StatusReason, oldCohort+" expected=") {
		return PreviousCohort
	}
	return ReleaseUnavailable
}

func ManagedServingHandoffs(snapshot RuntimeSnapshot) ([]ManagedServingHandoff, error) {
	v, present := snapshot.Facts[ManagedServingHandoffsFact]
	if !present {
		return nil, nil
	}
	raw, err := json.Marshal(v)
	if err != nil || len(raw) > 2<<20 {
		return nil, fmt.Errorf("managed handoff facts invalid")
	}
	var out []ManagedServingHandoff
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&out) != nil || d.Decode(&struct{}{}) != io.EOF || len(out) == 0 || len(out) > 4096 {
		return nil, fmt.Errorf("managed handoff facts invalid")
	}
	seen := map[string]bool{}
	for _, h := range out {
		key := h.TenantID + "\x00" + h.AppID
		for _, id := range []string{h.TenantID, h.AppID, h.ReleaseID, h.OperationID} {
			if id == "" || id != strings.TrimSpace(id) {
				return nil, fmt.Errorf("managed handoff identity invalid")
			}
		}
		if seen[key] || !snapshot.IsolateTrafficAvailability {
			return nil, fmt.Errorf("managed handoff owner invalid")
		}
		seen[key] = true
		found := false
		for _, r := range snapshot.Releases {
			if h.MatchesPendingRelease(r) {
				found = true
			}
		}
		part := false
		for _, p := range snapshot.RetainedTrafficPartitions {
			if p.TenantID == h.TenantID && p.AppID == h.AppID {
				part = true
			}
		}
		if !found || !part {
			return nil, fmt.Errorf("managed handoff requires unavailable transition and retained source")
		}
	}
	return out, nil
}

func managedHandoffRetainsOrigin(route CompiledRoute, policy PolicySnapshot, snapshot RuntimeSnapshot) bool {
	if route.Status != model.EdgeRouteStatusUnavailable || route.OriginCode != model.OriginImageMismatch {
		return false
	}
	handoffs, err := ManagedServingHandoffs(snapshot)
	if err != nil {
		return false
	}
	for _, h := range handoffs {
		if h.TenantID != route.TenantID || h.AppID != route.AppID || route.OriginRef == "" || route.DeploymentGeneration != h.OperationID {
			continue
		}
		for _, p := range policy.TrafficConstraints {
			if p.AppID == h.AppID && p.TenantID == h.TenantID && p.Mode == model.AppTrafficModeSingle && p.StableReleaseID == h.ReleaseID && p.StableWeight == 100 && p.CandidateWeight == 0 && p.CandidateReleaseID == "" {
				return true
			}
		}
	}
	return false
}
