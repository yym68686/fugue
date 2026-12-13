package platformproducer

import (
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/model/edgeadmission"
	"fugue/internal/platformconfig"
)

const MaxOfflineRecoveryEvidenceBytes = 64 * 4096

const OfflineRecoveryFact = "offline_edge_recovery"
const OfflineRecoveryMetadata = "producer_offline_recovery"
const OfflinePredecessorMetadata = "producer_offline_predecessor"

type OfflineEdgeRecoveryPolicy struct {
	QuotaReset           *QuotaReset             `json:"quota_reset,omitempty"`
	PassiveSince         time.Time               `json:"passive_since,omitzero"`
	Hostname             string                  `json:"hostname"`
	Path                 string                  `json:"path"`
	ProbeIntervalSeconds int                     `json:"probe_interval_seconds"`
	ProbeTimeoutSeconds  int                     `json:"probe_timeout_seconds"`
	SuccessThreshold     int                     `json:"success_threshold"`
	FailureThreshold     int                     `json:"failure_threshold"`
	FreshnessSeconds     int                     `json:"freshness_seconds"`
	Capacity             *CapacityRecoveryPolicy `json:"capacity,omitempty"`
	WorkerTarget         *OfflineWorkerTarget    `json:"worker_target,omitempty"`
}

// OfflineWorkerTarget is a durable desired release, not an observation of the
// running Worker. Its artifact receipt is scoped to this physical ingress by
// the Guardian's completed local handoff. It does not authorize a cutover.
type OfflineWorkerTarget struct {
	NodeUID         string `json:"node_uid"`
	ServiceUID      string `json:"service_uid"`
	ReleaseDigest   string `json:"release_digest"`
	WorkerSourceSHA string `json:"worker_source_sha"`
	WorkerImage     string `json:"worker_image_digest"`
}

func (t OfflineWorkerTarget) valid() bool {
	return offlineKubernetesUID.MatchString(t.NodeUID) && offlineKubernetesUID.MatchString(t.ServiceUID) &&
		t.NodeUID != t.ServiceUID && ValidDigest(t.ReleaseDigest) && ValidDigest(t.WorkerImage) &&
		len(t.WorkerSourceSHA) == 40 && strings.Trim(t.WorkerSourceSHA, "0123456789abcdef") == ""
}

func (t OfflineWorkerTarget) Matches(c CapacityCodeIdentity) bool {
	return t.valid() && c.Valid() && c.NodeUID == t.NodeUID && c.ServiceUID == t.ServiceUID &&
		c.WorkerReleaseDigest == t.ReleaseDigest && c.WorkerSourceSHA == t.WorkerSourceSHA &&
		c.WorkerImageDigest == t.WorkerImage
}

func (p OfflineEdgeRecoveryPolicy) Validate() error {
	if p.QuotaReset != nil && (p.PassiveSince.IsZero() || !p.QuotaReset.valid(p.PassiveSince)) {
		return fmt.Errorf("invalid quota reset authorization")
	}
	if !p.PassiveSince.IsZero() {
		if p.Capacity != nil || p.Hostname != "" || p.Path != "" || p.ProbeIntervalSeconds != 0 || p.ProbeTimeoutSeconds != 0 || p.FreshnessSeconds != 0 {
			return fmt.Errorf("passive recovery cannot include active probe settings")
		}
		if p.SuccessThreshold < 1 || p.SuccessThreshold > 5 || p.FailureThreshold != 1 || p.WorkerTarget != nil && !p.WorkerTarget.valid() {
			return fmt.Errorf("invalid passive recovery thresholds or Worker identity")
		}
		return nil
	}
	u, err := url.ParseRequestURI(p.Path)
	if p.Hostname == "" || len(p.Hostname) > 253 || strings.ToLower(p.Hostname) != p.Hostname || !strings.Contains(p.Hostname, ".") || len(p.Path) > 1024 || !strings.HasPrefix(p.Path, "/") || strings.HasPrefix(p.Path, "//") || err != nil || u.RawQuery != "" || u.Fragment != "" || u.Host != "" {
		return fmt.Errorf("invalid recovery probe target")
	}
	for _, label := range strings.Split(p.Hostname, ".") {
		if !offlineIdentity.MatchString(label) || len(label) > 63 || strings.HasSuffix(label, "-") {
			return fmt.Errorf("invalid recovery probe hostname")
		}
	}
	thresholds := p.SuccessThreshold >= 2 && p.SuccessThreshold <= 5 && p.FailureThreshold >= 1 && p.FailureThreshold <= 3
	if p.Capacity != nil && p.Capacity.Version == CapacitySingleVersion {
		thresholds = p.SuccessThreshold == 1 && p.FailureThreshold == 1
	}
	if p.ProbeIntervalSeconds < 300 || p.ProbeIntervalSeconds > 3600 || p.ProbeTimeoutSeconds < 1 || p.ProbeTimeoutSeconds > 5 || !thresholds || p.FreshnessSeconds < 600 || p.FreshnessSeconds > 10800 || p.FreshnessSeconds < 2*p.ProbeIntervalSeconds+p.ProbeTimeoutSeconds {
		return fmt.Errorf("recovery probe bounds invalid")
	}
	if p.Capacity != nil && (p.Capacity.Validate() != nil || p.Capacity.MinimumStableSeconds > p.FreshnessSeconds) {
		return fmt.Errorf("capacity recovery policy is invalid or exceeds observation continuity")
	}
	if p.Capacity != nil && p.Capacity.Version == CapacityContinuityVersion && p.Capacity.RetainAdmissionSeconds < p.FreshnessSeconds {
		return fmt.Errorf("capacity retention cannot be shorter than freshness")
	}
	if p.WorkerTarget != nil && !p.WorkerTarget.valid() {
		return fmt.Errorf("offline Worker target requires exact physical ingress and immutable release identity")
	}
	return nil
}

// This is a rebuildable observation. Only a signed candidate can pin it for
// historical membership; this checkpoint is never serving authority.
type OfflineRecoveryObservation struct {
	Penalty              *edgeadmission.Penalty      `json:"forwarding_penalty,omitempty"`
	Trial                bool                        `json:"trial,omitempty"`
	PassiveIdentitySince time.Time                   `json:"passive_identity_since,omitzero"`
	PassiveFailure       time.Time                   `json:"passive_failure,omitzero"`
	CodeDetail           string                      `json:"code_detail,omitempty"`
	CodePlan             *model.EdgeCodeRecoveryPlan `json:"code_plan,omitempty"`
	EdgeID               string                      `json:"edge_id"`
	DeclarationDigest    string                      `json:"declaration_digest"`
	LastAttempt          time.Time                   `json:"last_attempt"`
	LastSuccess          time.Time                   `json:"last_success"`
	ProofValidUntil      time.Time                   `json:"proof_valid_until"`
	Successes            int                         `json:"successes"`
	Failures             int                         `json:"failures"`
	Admitted             bool                        `json:"admitted"`
	FirstSuccess         time.Time                   `json:"first_success,omitzero"`
	LastResult           string                      `json:"last_result,omitempty"`
	Capacity             *CapacityRecoveryEvidence   `json:"capacity,omitempty"`
	RouteCode            *CapacityCodeIdentity       `json:"route_code,omitempty"`
}

func OfflineRecoveryKey(hold OfflineEdge) string {
	return "edge-offline-recovery/" + OfflineRecoveryDigest(hold)
}
func OfflineRecoveryDigest(hold OfflineEdge) string {
	if hold.Recovery != nil && hold.Recovery.QuotaReset != nil && hold.Recovery.QuotaReset.ProviderSignature != "" {
		hold = hold.pendingProviderHold()
	}
	// A separate hosted Worker registration is not new DNS recovery evidence
	// and must not reset or advance the existing DNS recovery window.
	hold.KeepHostedRouteTLS = false
	// A grant to prepare a particular independent incarnation under the same
	// enrollment is not a new DNS hold, eligibility decision or observation.
	if enrollment := hold.WorkerEnrollment; enrollment != nil && enrollment.IndependentDeployment != nil {
		copy := *enrollment
		copy.IndependentDeployment = nil
		hold.WorkerEnrollment = &copy
	}
	d, _ := platformconfig.Digest(hold)
	return d
}

// RecordPassive consumes cumulative Front timestamps. Repeated reads of the
// same connection must never advance the recovery threshold.
func (o OfflineRecoveryObservation) RecordPassive(hold OfflineEdge, code CapacityCodeIdentity, failure, success, observed time.Time) OfflineRecoveryObservation {
	p := hold.Recovery
	if p == nil || p.PassiveSince.IsZero() || p.Validate() != nil || !code.Valid() || observed.Before(p.PassiveSince) || failure.After(observed) || success.After(observed) {
		return o
	}
	digest := OfflineRecoveryDigest(hold)
	if o.DeclarationDigest == digest && observed.Before(o.LastAttempt) {
		return o
	}
	if o.DeclarationDigest != digest || o.EdgeID != hold.EdgeID {
		o = OfflineRecoveryObservation{EdgeID: hold.EdgeID, DeclarationDigest: digest, RouteCode: &code, PassiveIdentitySince: observed, LastAttempt: observed}
	} else if o.RouteCode == nil || *o.RouteCode != code {
		o = OfflineRecoveryObservation{EdgeID: hold.EdgeID, DeclarationDigest: digest, RouteCode: &code, PassiveIdentitySince: observed, LastAttempt: observed, PassiveFailure: o.PassiveFailure, Penalty: o.Penalty}
	}
	o.Trial = false
	// An observation persisted by a previous release can predate the reset.
	// Replay is allowed to keep the failure history, never its success quorum.
	if p.QuotaReset != nil && o.Successes > 0 && !hold.TrialAuthorized(o.FirstSuccess) {
		o.FirstSuccess, o.LastSuccess = time.Time{}, time.Time{}
		o.Successes, o.Admitted, o.LastResult = 0, false, ""
	}
	if o.Penalty == nil && !o.PassiveFailure.IsZero() && !o.Admitted {
		penalty := (edgeadmission.Penalty{}).Observe(o.PassiveFailure, time.Time{}, observed)
		o.Penalty = &penalty
	}
	if failure.After(p.PassiveSince) && !failure.Before(o.PassiveIdentitySince) && failure.After(o.PassiveFailure) && !failure.Before(o.LastSuccess) {
		var penalty edgeadmission.Penalty
		if o.Penalty != nil {
			penalty = *o.Penalty
		}
		penalty = penalty.Observe(failure, time.Time{}, observed)
		o.Penalty = &penalty
		o.PassiveFailure = failure
		o.LastAttempt = observed
		o.FirstSuccess, o.LastSuccess = time.Time{}, time.Time{}
		o.Admitted, o.Successes, o.Failures = false, 0, 1
		o.LastResult = "passive_forward_failed"
	}
	if !success.After(p.PassiveSince) || !success.After(o.PassiveIdentitySince) || !success.After(o.PassiveFailure) || !success.After(o.LastSuccess) || o.Admitted {
		return o
	}
	if p.QuotaReset != nil && !hold.TrialAuthorized(success) || hold.TrialAuthorized(observed) && o.Penalty != nil && o.Penalty.Suspended(success) {
		return o
	}
	if o.Successes == 0 {
		o.FirstSuccess = success
	}
	o.LastAttempt, o.LastSuccess, o.Failures = observed, success, 0
	o.Successes++
	o.Admitted = o.Successes == p.SuccessThreshold
	o.LastResult = "passive_forward_verified"
	if o.Admitted {
		o.Penalty = nil
		o.PassiveFailure = time.Time{}
	}
	return o
}

func (o OfflineRecoveryObservation) Ready(hold OfflineEdge, at time.Time) bool {
	if o.Trial {
		return !o.Admitted && o.trialReady(hold, at)
	}
	p := hold.Recovery
	if p != nil && !p.PassiveSince.IsZero() {
		return p.Validate() == nil && o.passiveIdentityBound(hold, at) &&
			(p.QuotaReset == nil || hold.TrialAuthorized(o.FirstSuccess)) &&
			o.LastResult == "passive_forward_verified" && o.Admitted && o.Failures == 0 &&
			o.FirstSuccess.After(o.PassiveIdentitySince) &&
			o.Successes == p.SuccessThreshold && o.FirstSuccess.After(p.PassiveSince) && o.FirstSuccess.After(o.PassiveFailure) &&
			!o.FirstSuccess.After(o.LastSuccess) && (p.SuccessThreshold == 1 || o.LastSuccess.After(o.FirstSuccess)) &&
			!o.LastSuccess.After(o.LastAttempt)
	}
	if p != nil && p.WorkerTarget != nil {
		if p.Capacity != nil {
			if o.Capacity == nil || !p.WorkerTarget.Matches(o.Capacity.Code) {
				return false
			}
		} else if o.RouteCode == nil || o.LastResult != "route_code_verified" || !p.WorkerTarget.Matches(*o.RouteCode) {
			return false
		}
	}
	if p != nil && p.Capacity != nil && p.Capacity.Version == CapacitySingleVersion {
		return o.singleReady(hold, at)
	}
	if p != nil && p.Capacity != nil && p.Capacity.Version == CapacityContinuityVersion {
		return o.continuityReady(hold, at)
	}
	if p != nil && p.Capacity != nil && (o.Successes != p.SuccessThreshold || o.Failures != 0 || o.LastResult != "capacity_verified" || !o.Capacity.Passes(*p.Capacity, hold.EdgeID) || !o.Capacity.CheckedAt.Equal(o.LastSuccess) || o.FirstSuccess.IsZero() || o.FirstSuccess.After(o.LastSuccess) || o.LastSuccess.Sub(o.FirstSuccess) < time.Duration(p.Capacity.MinimumStableSeconds)*time.Second) {
		return false
	}
	return p != nil && p.Validate() == nil && o.EdgeID == hold.EdgeID && o.DeclarationDigest == OfflineRecoveryDigest(hold) && o.Admitted && o.Successes >= 0 && o.Successes <= p.SuccessThreshold && o.Failures >= 0 && o.Failures < p.FailureThreshold && !at.IsZero() && !o.LastAttempt.IsZero() && !o.LastAttempt.After(at) && !o.LastSuccess.IsZero() && !o.LastSuccess.After(o.LastAttempt) && at.Sub(o.LastSuccess) <= time.Duration(p.FreshnessSeconds)*time.Second && at.Before(o.ProofValidUntil)
}

func (o OfflineRecoveryObservation) Record(hold OfflineEdge, at time.Time, passed bool, validUntil time.Time) OfflineRecoveryObservation {
	return o.RecordCapacity(hold, at, passed, validUntil, nil, "")
}

func (o OfflineRecoveryObservation) RecordCapacity(hold OfflineEdge, at time.Time, passed bool, validUntil time.Time, capacity *CapacityRecoveryEvidence, result string) OfflineRecoveryObservation {
	p := hold.Recovery
	if p == nil {
		return OfflineRecoveryObservation{}
	}
	if p.Capacity != nil && p.Capacity.Version == CapacitySingleVersion {
		return o.recordSingle(hold, at, passed, validUntil, capacity, result)
	}
	if p.Capacity != nil && p.Capacity.Version == CapacityContinuityVersion {
		return o.recordContinuity(hold, at, passed, validUntil, capacity, result)
	}
	if p.Capacity != nil {
		// Replaying one outcome cannot manufacture consecutive observations.
		if o.EdgeID == hold.EdgeID && o.DeclarationDigest == OfflineRecoveryDigest(hold) && !at.After(o.LastAttempt) {
			return o
		}
		passed = passed && result == "capacity_verified" && capacity.Passes(*p.Capacity, hold.EdgeID) && capacity.CheckedAt.Equal(at)
		if !sameCapacityCode(o.Capacity, capacity) {
			o.Successes, o.FirstSuccess, o.Admitted = 0, time.Time{}, false
		}
		if passed && o.EdgeID == hold.EdgeID && o.DeclarationDigest == OfflineRecoveryDigest(hold) && at.Sub(o.LastAttempt) < time.Duration(p.ProbeIntervalSeconds)*time.Second {
			return o
		}
	}
	if o.EdgeID != hold.EdgeID || o.DeclarationDigest != OfflineRecoveryDigest(hold) || o.LastAttempt.After(at) || !o.LastAttempt.IsZero() && at.Sub(o.LastAttempt) > time.Duration(p.FreshnessSeconds)*time.Second {
		o = OfflineRecoveryObservation{}
	}
	wasReady := o.Ready(hold, at)
	if o.LastSuccess.IsZero() || o.LastSuccess.After(at) || at.Sub(o.LastSuccess) > time.Duration(p.FreshnessSeconds)*time.Second {
		o.Successes = 0
		o.FirstSuccess = time.Time{}
	}
	o.EdgeID, o.DeclarationDigest = hold.EdgeID, OfflineRecoveryDigest(hold)
	o.LastAttempt = at
	o.LastResult = result
	if passed && validUntil.After(at) {
		if p.Capacity != nil && o.Successes == 0 {
			o.FirstSuccess = at
		}
		o.Successes = min(o.Successes+1, p.SuccessThreshold)
		o.Failures = 0
		o.LastSuccess, o.ProofValidUntil = at, validUntil
		o.Admitted = wasReady || o.Successes >= p.SuccessThreshold
		if p.Capacity != nil {
			copy := *capacity
			o.Capacity = &copy
			o.Admitted = o.Admitted && at.Sub(o.FirstSuccess) >= time.Duration(p.Capacity.MinimumStableSeconds)*time.Second
		}
	} else {
		o.Successes = 0
		o.FirstSuccess = time.Time{}
		o.Failures = min(o.Failures+1, p.FailureThreshold)
		o.Admitted = wasReady && o.Failures < p.FailureThreshold
		if p.Capacity != nil {
			o.Capacity, o.Admitted = nil, false
		}
	}
	return o
}

// EffectiveOfflineHolds always validates every pinned identity, including
// recovered identities, before using fresh runtime evidence.
func EffectiveOfflineHolds(nodes []model.EdgeNode, holds []OfflineEdge, observations []OfflineRecoveryObservation, at time.Time) ([]OfflineEdge, error) {
	if err := ValidateOfflineEdges(holds); err != nil {
		return nil, err
	}
	byID := map[string]model.EdgeNode{}
	for _, n := range nodes {
		if _, ok := byID[n.ID]; ok {
			return nil, fmt.Errorf("ambiguous endpoint inventory")
		}
		byID[n.ID] = n
	}
	ready := map[string]OfflineRecoveryObservation{}
	for _, o := range observations {
		if _, ok := ready[o.EdgeID]; ok {
			return nil, fmt.Errorf("duplicate recovery observation")
		}
		ready[o.EdgeID] = o
	}
	out := []OfflineEdge{}
	for _, h := range holds {
		n, ok := byID[h.EdgeID]
		if !ok || n.EdgeGroupID != h.EdgeGroupID || n.PublicIPv4 != h.PublicIPv4 {
			return nil, fmt.Errorf("offline endpoint identity changed or absent")
		}
		if !ready[h.EdgeID].Ready(h, at) {
			out = append(out, h)
		}
	}
	return out, nil
}

// PublicationOfflineHolds consumes only the exact parent's signed evidence.
// Missing metadata preserves legacy indefinite holds. Never consult today's
// checkpoint or clock when replaying an existing full/LKG publication.
func PublicationOfflineHolds(parent model.PlatformArtifact, holds []OfflineEdge) ([]OfflineEdge, error) {
	raw := parent.Metadata[OfflineRecoveryMetadata]
	if raw == "" {
		return holds, nil
	}
	var evidence struct {
		CapturedAt   time.Time                    `json:"captured_at"`
		Observations []OfflineRecoveryObservation `json:"observations"`
	}
	if len(raw) > MaxOfflineRecoveryEvidenceBytes || json.Unmarshal([]byte(raw), &evidence) != nil || evidence.CapturedAt.IsZero() || evidence.CapturedAt.After(parent.Provenance.SignedAt) || len(evidence.Observations) == 0 || len(evidence.Observations) > len(holds) {
		return nil, fmt.Errorf("invalid pinned recovery evidence")
	}
	known := map[string]OfflineEdge{}
	for _, h := range holds {
		known[h.EdgeID] = h
	}
	recovered := map[string]bool{}
	for _, o := range evidence.Observations {
		h, ok := known[o.EdgeID]
		if !ok || recovered[o.EdgeID] || !o.Ready(h, evidence.CapturedAt) {
			return nil, fmt.Errorf("unbound recovery evidence")
		}
		recovered[o.EdgeID] = true
	}
	out := []OfflineEdge{}
	for _, h := range holds {
		if !recovered[h.EdgeID] {
			out = append(out, h)
		}
	}
	return out, nil
}
