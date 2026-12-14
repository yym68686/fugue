package releaseguardian

import (
	"errors"

	"fugue/internal/declarativerelease"
)

// Role is assigned where the live authority and both serving workloads
// are checked. A DaemonSet name, label or probe order cannot prove it.
type WorkloadFault struct {
	Kind      string `json:"kind"`
	Name      string `json:"name"`
	Role      string `json:"role"`
	Code      string `json:"code"`
	ConfigSHA string `json:"configSHA"`
}

const (
	primary           = "primary"
	member            = "member"
	inactive          = "inactive"
	identityMismatch  = "release_identity"
	imageMismatch     = "image_identity"
	edgePodMismatch   = "edge_pod_identity"
	rolloutIncomplete = "rollout_incomplete"
	runtimeFailure    = "runtime_failure"
)

func (f WorkloadFault) valid() bool {
	if f.Name == "" || (f.Kind != "Deployment" && f.Kind != "DaemonSet") || !shaPattern.MatchString(f.ConfigSHA) {
		return false
	}
	switch f.Role {
	case primary, member:
	case inactive:
		if f.Kind != "DaemonSet" {
			return false
		}
	default:
		return false
	}
	switch f.Code {
	case identityMismatch, imageMismatch, rolloutIncomplete, runtimeFailure:
		return true
	case edgePodMismatch:
		return f.Kind == "DaemonSet"
	}
	return false
}

func (h LayerHealth) inactiveRollout() bool {
	return h.State == HealthDegraded && h.Workload.valid() && h.Workload.Role == inactive && h.Workload.Code == rolloutIncomplete
}

func (h LayerHealth) identityDrift() bool {
	f := h.Workload
	return h.State == HealthDegraded && f.valid() && (f.Code == identityMismatch || f.Code == edgePodMismatch || f.Code == imageMismatch && f.Role == primary)
}

func (h LayerHealth) primaryDrift(kind string) bool {
	return h.identityDrift() && h.Workload.Role == primary && h.Workload.Kind == kind && h.Workload.Code == identityMismatch
}

// Wrap errors at the observation boundary, before any display formatting.
type workloadFailure struct {
	fault WorkloadFault
	cause error
}

func (e *workloadFailure) Error() string { return e.cause.Error() }
func (e *workloadFailure) Unwrap() error { return e.cause }

var (
	errDeploymentIdentity = errors.New("Deployment release identity differs from the stable record")
	errDaemonSetIdentity  = errors.New("DaemonSet release identity differs from the stable record")
	errImageIdentity      = errors.New("workload image differs from the stable record")
	errEdgePodIdentity    = errors.New("required Edge Pod release identity differs from the stable record")
	errMemberIdentity     = errors.New("release identity differs from the stable record")
	errRollout            = errors.New("rollout is incomplete")
	errObservation        = errors.New("observation unavailable")
)

func observedFailure(kind, name, role, sha string, err error) *workloadFailure {
	f := WorkloadFault{Kind: kind, Name: name, Role: role, ConfigSHA: sha, Code: runtimeFailure}
	switch {
	case errors.Is(err, errDeploymentIdentity), errors.Is(err, errDaemonSetIdentity), errors.Is(err, errMemberIdentity):
		f.Code = identityMismatch
	case errors.Is(err, errEdgePodIdentity):
		f.Code = edgePodMismatch
	case errors.Is(err, errImageIdentity):
		f.Code = imageMismatch
	case errors.Is(err, errRollout), errors.Is(err, errHeldEdgePodNotReady):
		f.Code = rolloutIncomplete
	case errors.Is(err, errObservation), errors.Is(err, errHeldEdgeCoverageUnproven):
		f.Code = "unproven"
	}
	return &workloadFailure{f, err}
}

type RecoveryFence string

const (
	LocalFence      RecoveryFence = "local"
	DependencyFence RecoveryFence = "dependency"
	LKGUnproven     RecoveryFence = "lkg_unproven"
	RolloutUnknown  RecoveryFence = "rollout_unknown"
)

// Keep the v1 status wire format and digest readable by older strict
// readers during rollout. Both values are committed by the same ConfigMap CAS.
const decisionKey = "decision-v1.json"

type decisionFacts struct {
	StatusDigest string        `json:"statusDigest"`
	Fence        RecoveryFence `json:"fence"`
	Local        WorkloadFault `json:"local"`
	Observation  string        `json:"observation,omitempty"`
}

// The v1 status covers the local evidence digest. Bind nonempty decision
// facts to the status in both directions without changing its wire schema.
func (s ReleaseStatus) decisionFacts() decisionFacts {
	return decisionFacts{Fence: s.Fence, Local: s.Health.Local.Workload, Observation: s.localObservation}
}

func (f decisionFacts) commitment() (string, error) {
	f.StatusDigest = ""
	raw, err := declarativerelease.CanonicalJSON(f)
	return digest(raw), err
}

func (s ReleaseStatus) decisionData() (string, error) {
	f := s.decisionFacts()
	f.StatusDigest = s.StatusDigest
	raw, err := declarativerelease.CanonicalJSON(f)
	return string(raw), err
}

func readStatus(data map[string]string, s *ReleaseStatus) error {
	if err := decodeStrict([]byte(data["status.json"]), s); err != nil {
		return err
	}
	s.Fence, s.Health.Local.Workload, s.localObservation = "", WorkloadFault{}, ""
	raw, ok := data[decisionKey]
	if !ok {
		// Legacy status proves no recovery authority. Fresh observations
		// can establish a new fence, never infer one from legacy prose.
		return nil
	}
	var facts decisionFacts
	if decodeStrict([]byte(raw), &facts) != nil || facts.StatusDigest != s.StatusDigest {
		return errors.New("Guardian decision does not match status")
	}
	switch facts.Fence {
	case "", LocalFence, DependencyFence, LKGUnproven, RolloutUnknown:
	default:
		return errors.New("unknown Guardian recovery fence")
	}
	expected, err := facts.commitment()
	if err != nil || expected != s.Health.Local.EvidenceDigest {
		return errors.New("Guardian recovery facts differ from sealed evidence")
	}
	s.Fence, s.Health.Local.Workload, s.localObservation = facts.Fence, facts.Local, facts.Observation
	return nil
}
