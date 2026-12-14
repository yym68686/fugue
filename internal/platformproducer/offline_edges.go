package platformproducer

import (
	"fmt"
	"net/netip"
	"reflect"
	"regexp"
	"slices"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformcontrol"
)

type OfflineEdge struct {
	EdgeID               string                     `json:"edge_id"`
	EdgeGroupID          string                     `json:"edge_group_id"`
	PublicIPv4           string                     `json:"public_ipv4"`
	Reason               string                     `json:"reason"`
	ExpectedRecoveryDate string                     `json:"expected_recovery_date,omitempty"`
	Recovery             *OfflineEdgeRecoveryPolicy `json:"recovery,omitempty"`
	WorkerEnrollment     *OfflineWorkerEnrollment   `json:"worker_enrollment,omitempty"`
	KeepHostedRouteTLS   bool                       `json:"keep_hosted_route_tls,omitempty"`
}

// OfflineWorkerEnrollment authorizes a fresh global consumer incarnation on
// the same physical Node. It cannot inherit a retired identity or its evidence.
type OfflineWorkerEnrollment struct {
	ID                    string                   `json:"id"`
	NodeUID               string                   `json:"node_uid"`
	ServiceAccount        string                   `json:"service_account"`
	DaemonSetUIDs         []string                 `json:"daemonset_uids"`
	PodCreatedAfter       string                   `json:"pod_created_after"`
	IndependentDeployment *OfflineWorkerDeployment `json:"independent_deployment,omitempty"`
}

// OfflineWorkerDeployment is an additive handoff grant for the same
// enrolled consumer; it does not replace the signed DNS recovery identity.
type OfflineWorkerDeployment struct {
	Name       string `json:"name"`
	UID        string `json:"uid"`
	EdgeImage  string `json:"edge_image"`
	CaddyImage string `json:"caddy_image"`
}

var offlineIdentity = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,127}$`)
var offlineGroup = regexp.MustCompile(`^edge-group-[a-z0-9]+(?:-[a-z0-9]+)*$`)
var offlineKubernetesUID = regexp.MustCompile(`^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$`)
var offlineWorkerImage = regexp.MustCompile(`^[a-z0-9][a-z0-9._:-]*(/[a-z0-9][a-z0-9._-]*)+@sha256:[a-f0-9]{64}$`)

func (e OfflineWorkerEnrollment) Validate() error {
	cutover, err := time.Parse(time.RFC3339, e.PodCreatedAfter)
	if !platformcontrol.ValidWorkerEnrollmentID(e.ID) || !offlineKubernetesUID.MatchString(e.NodeUID) || !offlineIdentity.MatchString(e.ServiceAccount) ||
		err != nil || cutover.IsZero() || cutover.UTC().Format(time.RFC3339) != e.PodCreatedAfter ||
		len(e.DaemonSetUIDs) < 1 || len(e.DaemonSetUIDs) > 2 {
		return fmt.Errorf("worker replacement enrollment requires exact Node and workload ownership")
	}
	for i, uid := range e.DaemonSetUIDs {
		if !offlineKubernetesUID.MatchString(uid) || i > 0 && e.DaemonSetUIDs[i-1] >= uid {
			return fmt.Errorf("ordered unique Worker workload UIDs required")
		}
	}
	if d := e.IndependentDeployment; d != nil {
		if !offlineKubernetesUID.MatchString(d.UID) || d.UID == e.NodeUID || slices.Contains(e.DaemonSetUIDs, d.UID) ||
			len(validation.IsDNS1123Subdomain(d.Name)) != 0 || len(d.EdgeImage) > 512 || len(d.CaddyImage) > 512 ||
			!offlineWorkerImage.MatchString(d.EdgeImage) || !offlineWorkerImage.MatchString(d.CaddyImage) {
			return fmt.Errorf("independent Worker requires exact Deployment ownership and digest-pinned images")
		}
	}
	return nil
}

func ValidateOfflineEdges(holds []OfflineEdge) error {
	if len(holds) > 64 {
		return fmt.Errorf("offline endpoint declaration exceeds bound")
	}
	enrollments := map[string]bool{}
	for index, hold := range holds {
		address, err := netip.ParseAddr(hold.PublicIPv4)
		if !offlineIdentity.MatchString(hold.EdgeID) || !offlineGroup.MatchString(hold.EdgeGroupID) || err != nil || !address.Is4() || !platformconfig.PublicDNSFlattenIP(address) || address.String() != hold.PublicIPv4 || index > 0 && holds[index-1].EdgeID >= hold.EdgeID {
			return fmt.Errorf("offline endpoint identity must be canonical and unique")
		}
		if hold.Reason != "quota_exhausted" && hold.Reason != "maintenance" && hold.Reason != "network_unavailable" {
			return fmt.Errorf("offline endpoint reason invalid")
		}
		if hold.ExpectedRecoveryDate != "" {
			if _, err := time.Parse(time.DateOnly, hold.ExpectedRecoveryDate); err != nil {
				return fmt.Errorf("offline recovery date invalid")
			}
		}
		if hold.Recovery != nil {
			if hold.Recovery.QuotaReset != nil && hold.Reason != "quota_exhausted" {
				return fmt.Errorf("quota reset requires a quota hold")
			}
			if err := hold.Recovery.Validate(); err != nil {
				return err
			}
			if reset := hold.Recovery.QuotaReset; reset != nil && reset.ProviderSignature != "" && !hold.providerReportValid() {
				return fmt.Errorf("invalid provider quota reset signature for suspended endpoint")
			}
			if p := hold.Recovery.Capacity; p != nil && slices.Contains(p.ReferenceEdgeIDs, hold.EdgeID) {
				return fmt.Errorf("capacity reference must be another physical Edge")
			}
		}
		if hold.KeepHostedRouteTLS && (hold.Reason != "quota_exhausted" || hold.Recovery == nil) {
			return fmt.Errorf("hosted route/TLS retention requires an explicit quota recovery hold")
		}
		if e := hold.WorkerEnrollment; e != nil {
			if hold.Recovery == nil || e.Validate() != nil || enrollments[e.ID] {
				return fmt.Errorf("unique replacement Worker enrollment requires a recovery policy")
			}
			if target := hold.Recovery.WorkerTarget; target != nil && target.NodeUID != e.NodeUID {
				return fmt.Errorf("offline Worker target belongs to a different physical Node than its enrollment")
			}
			enrollments[e.ID] = true
		}
	}
	return nil
}

func SelectDNSCandidateEndpoints(nodes []model.EdgeNode, holds []OfflineEdge) ([]model.EdgeNode, error) {
	if err := ValidateOfflineEdges(holds); err != nil {
		return nil, err
	}
	byID := make(map[string]OfflineEdge, len(holds))
	for _, hold := range holds {
		byID[hold.EdgeID] = hold
	}
	selected := make([]model.EdgeNode, 0, len(nodes))
	seen := make(map[string]bool, len(nodes))
	for _, node := range nodes {
		if seen[node.ID] {
			return nil, fmt.Errorf("ambiguous endpoint inventory")
		}
		seen[node.ID] = true
		if hold, exists := byID[node.ID]; exists {
			if hold.EdgeGroupID != node.EdgeGroupID || hold.PublicIPv4 != node.PublicIPv4 {
				return nil, fmt.Errorf("offline endpoint identity changed")
			}
			continue
		}
		selected = append(selected, node)
	}
	for _, hold := range holds {
		if !seen[hold.EdgeID] {
			return nil, fmt.Errorf("offline endpoint absent from declared inventory")
		}
	}
	if len(selected) == 0 {
		return nil, fmt.Errorf("offline intent removes every DNS candidate")
	}
	return selected, nil
}

func ValidateOfflineEdgeUpdate(previous, next Policy, static, oldDNS, newDNS model.PlatformArtifact) error {
	return validatePhysicalDNSUpdate(previous, next, static, oldDNS, newDNS, "edge_offline")
}

// ValidateOfflineCapacityHandoff is narrower than offline intent admission:
// custody can cross a capacity-policy change, but the existing exclusions
// must remain. Without a candidate only the predecessor can be checked.
func ValidateOfflineCapacityHandoff(previous, next Policy, static, oldDNS, newDNS, prior model.PlatformArtifact, candidate *model.PlatformArtifact) ([]OfflineEdge, error) {
	if err := ValidateOfflineEdgeUpdate(previous, next, static, oldDNS, newDNS); err != nil {
		return nil, err
	}
	intent, err := DecodeStaticIntent(static)
	if err != nil {
		return nil, err
	}
	before, err := DecodeProjectionPolicy(oldDNS, intent.Consumers, previous.HostedZoneTemplates)
	if err != nil {
		return nil, err
	}
	after, err := DecodeProjectionPolicy(newDNS, intent.Consumers, next.HostedZoneTemplates)
	if err != nil {
		return nil, err
	}
	return validateOfflineCapacityHandoffMembership(prior, candidate, before.OfflineEdges, after.OfflineEdges)
}

func offlineCapacityOnlyChangedEdge(before, after []OfflineEdge, signedAt time.Time) (string, error) {
	bad := fmt.Errorf("hosted custody transition must change only one existing quota capacity recovery contract")
	if len(before) != len(after) {
		return "", bad
	}
	var changed string
	for i, old := range before {
		next := after[i]
		if reflect.DeepEqual(old, next) {
			continue
		}
		if changed != "" || old.EdgeID != next.EdgeID || old.Reason != "quota_exhausted" ||
			old.Recovery == nil || next.Recovery == nil {
			return "", bad
		}
		recovery := *next.Recovery
		switch {
		case !old.Recovery.PassiveSince.IsZero():
			if old.Recovery.Validate() != nil || recovery.Validate() != nil {
				return "", bad
			}
			// Retire only an elapsed one-time authorization. Use the signed
			// predecessor's time so capture and later replay agree. Recurring
			// and provider controls cannot turn into network-only admission.
			if next.Reason == "network_unavailable" && recovery.QuotaReset == nil {
				reset := old.Recovery.QuotaReset
				if reset == nil || reset.Mode != "scheduled_reset" || reset.ResetAt.IsZero() || !old.TrialAuthorized(signedAt) {
					return "", bad
				}
				next.Reason = old.Reason
			}
			recovery.QuotaReset = old.Recovery.QuotaReset
		case !recovery.PassiveSince.IsZero():
			if old.Recovery.Validate() != nil || recovery.Validate() != nil {
				return "", bad
			}
			recovery = *old.Recovery
		default:
			if old.Recovery.Capacity == nil || recovery.Capacity == nil || reflect.DeepEqual(old.Recovery.Capacity, recovery.Capacity) {
				return "", bad
			}
			recovery.Capacity = old.Recovery.Capacity
			recovery.SuccessThreshold, recovery.FailureThreshold = old.Recovery.SuccessThreshold, old.Recovery.FailureThreshold
		}
		next.Recovery = &recovery
		if !reflect.DeepEqual(old, next) {
			return "", bad
		}
		changed = old.EdgeID
	}
	if changed == "" {
		return "", bad
	}
	return changed, nil
}

// OfflineHandoffHolds is shared by capture and signed publication replay.
// A change of recovery contract cannot simultaneously admit the changed
// endpoint or admit another previously excluded member.
func OfflineHandoffHolds(prior model.PlatformArtifact, before, after []OfflineEdge) (previous, required []OfflineEdge, err error) {
	changed, err := offlineCapacityOnlyChangedEdge(before, after, prior.Provenance.SignedAt)
	if err != nil {
		return nil, nil, err
	}
	previous, err = PublicationOfflineHolds(prior, before)
	if err != nil {
		return nil, nil, err
	}
	for _, hold := range after {
		if hold.EdgeID == changed || slices.ContainsFunc(previous, func(old OfflineEdge) bool { return old.EdgeID == hold.EdgeID }) {
			required = append(required, hold)
		}
	}
	return previous, required, nil
}

func validateOfflineCapacityHandoffMembership(prior model.PlatformArtifact, candidate *model.PlatformArtifact, before, after []OfflineEdge) ([]OfflineEdge, error) {
	old, expected, err := OfflineHandoffHolds(prior, before, after)
	if err != nil || candidate == nil {
		return old, err
	}
	effective, err := PublicationOfflineHolds(*candidate, after)
	if err != nil {
		return nil, err
	}
	// Both lists are subsets of the exact same signed successor declaration.
	if !reflect.DeepEqual(expected, effective) {
		return nil, fmt.Errorf("capacity-policy handoff must exclude the changed edge and preserve unrelated membership")
	}
	return effective, nil
}

func validateOfflinePolicyDelta(previous, next ProjectionPolicyInput) error {
	if ValidateOfflineEdges(previous.OfflineEdges) != nil || ValidateOfflineEdges(next.OfflineEdges) != nil || reflect.DeepEqual(previous.OfflineEdges, next.OfflineEdges) {
		return fmt.Errorf("explicit changed offline intent required")
	}
	before := make(map[string]OfflineEdge, len(previous.OfflineEdges))
	for _, hold := range previous.OfflineEdges {
		before[hold.EdgeID] = hold
	}
	changes := 0
	for _, hold := range next.OfflineEdges {
		if old, exists := before[hold.EdgeID]; !exists || !reflect.DeepEqual(old, hold) {
			if hold.Recovery != nil && hold.Recovery.QuotaReset != nil && hold.Recovery.QuotaReset.ProviderSignature != "" && !reflect.DeepEqual(old, hold.pendingProviderHold()) {
				return fmt.Errorf("quota report requires the exact predecessor hold with a pinned provider key")
			}
			changes++
		}
		delete(before, hold.EdgeID)
	}
	changes += len(before)
	previous.Generation, next.Generation = "", ""
	previous.OfflineEdges, next.OfflineEdges = nil, nil
	if changes != 1 || !reflect.DeepEqual(previous, next) {
		return fmt.Errorf("offline transition must change one hold and preserve all other constraints")
	}
	return nil
}
