package platformproducer

import (
	"fmt"
	"maps"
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

// ValidateMaintenanceRecovery checks the same immutable inputs during
// activation and both phases of the hosted address handoff. A second change
// cannot be smuggled in while the verified baseline still excludes the host.
func ValidateMaintenanceRecovery(before, pending, restore Policy, static, originalDNS, pendingDNS, restoredDNS, prior model.PlatformArtifact, candidate *model.PlatformArtifact) ([]OfflineEdge, error) {
	if err := ValidateOfflineEdgeUpdate(before, pending, static, originalDNS, pendingDNS); err != nil {
		return nil, err
	}
	if err := ValidateOfflineEdgeUpdate(pending, restore, static, pendingDNS, restoredDNS); err != nil {
		return nil, err
	}
	// Re-issue the complete original policy at a higher sequence. In
	// particular the hold cannot gain a recovery policy or enrollment.
	restored := maps.Clone(restoredDNS.Content)
	restored["generation"] = originalDNS.Generation
	digest, err := platformconfig.Digest(restored)
	if err != nil || digest != originalDNS.ContentHash || restoredDNS.Generation == originalDNS.Generation {
		return nil, fmt.Errorf("recovery differs from the verified DNS source")
	}
	intent, err := DecodeStaticIntent(static)
	if err != nil {
		return nil, err
	}
	original, err := DecodeProjectionPolicy(originalDNS, intent.Consumers, before.HostedZoneTemplates)
	if err != nil {
		return nil, err
	}
	proposed, err := DecodeProjectionPolicy(pendingDNS, intent.Consumers, pending.HostedZoneTemplates)
	if err != nil {
		return nil, err
	}
	removed, added, err := singleOfflineChange(original.OfflineEdges, proposed.OfflineEdges)
	if err != nil || removed.Reason != "maintenance" || removed.Recovery != nil || added.EdgeID != "" {
		return nil, fmt.Errorf("recovery requires the removal of one plain maintenance hold")
	}
	held, err := PublicationOfflineHolds(prior, original.OfflineEdges)
	if err != nil || !slices.ContainsFunc(held, func(h OfflineEdge) bool { return sameOfflineEdge(h, removed) }) {
		return nil, fmt.Errorf("maintenance is absent from the signed baseline")
	}
	if candidate != nil {
		effective, err := PublicationOfflineHolds(*candidate, original.OfflineEdges)
		if err != nil || !slices.EqualFunc(held, effective, sameOfflineEdge) {
			return nil, fmt.Errorf("recovery changed effective membership")
		}
	}
	return held, nil
}

// ValidateHostedOfflineHandoff checks a single signed endpoint change at
// producer activation and again against the exact selected publication.
// Passing a candidate additionally verifies its effective membership.
func ValidateHostedOfflineHandoff(previous, next Policy, static, oldDNS, newDNS, prior model.PlatformArtifact, candidate *model.PlatformArtifact) ([]OfflineEdge, error) {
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
	return validateHostedOfflineMembership(prior, candidate, before.OfflineEdges, after.OfflineEdges)
}

// The declarations are canonical sorted sets. An empty side denotes an
// insertion or removal. Reject a rename or a second change before applying
// the rules for the individual contract.
func singleOfflineChange(before, after []OfflineEdge) (old, next OfflineEdge, err error) {
	if err = ValidateOfflineEdges(before); err != nil {
		return
	}
	if err = ValidateOfflineEdges(after); err != nil {
		return
	}
	for len(before) > 0 && len(after) > 0 && reflect.DeepEqual(before[0], after[0]) {
		before, after = before[1:], after[1:]
	}
	bad := fmt.Errorf("offline transition must change exactly one endpoint")
	switch len(after) - len(before) {
	case 1:
		next, after = after[0], after[1:]
	case -1:
		old, before = before[0], before[1:]
	case 0:
		if len(before) == 0 || before[0].EdgeID != after[0].EdgeID {
			return old, next, bad
		}
		old, next = before[0], after[0]
		before, after = before[1:], after[1:]
	default:
		return old, next, bad
	}
	if !slices.EqualFunc(before, after, sameOfflineEdge) {
		return OfflineEdge{}, OfflineEdge{}, bad
	}
	return old, next, nil
}

func sameOfflineEdge(a, b OfflineEdge) bool { return reflect.DeepEqual(a, b) }

func hostedOfflineChange(before, after []OfflineEdge, signedAt time.Time) (string, error) {
	old, next, err := singleOfflineChange(before, after)
	if err != nil {
		return "", err
	}
	// Plain maintenance is an explicit operator action. It can replace
	// passive network monitoring, never quota, deployment or Worker grants.
	if old.Reason == "maintenance" && old.Recovery == nil && next.EdgeID == "" {
		return old.EdgeID, nil
	}
	if next.Reason == "maintenance" && next.Recovery == nil {
		if old.EdgeID == "" {
			return next.EdgeID, nil
		}
		if old.Reason == "network_unavailable" && old.Recovery != nil && !old.Recovery.PassiveSince.IsZero() && old.Recovery.WorkerTarget == nil {
			old.Reason, old.Recovery = next.Reason, nil
			if sameOfflineEdge(old, next) {
				return next.EdgeID, nil
			}
		}
	}
	if quotaHandoff(old, next, signedAt) {
		return next.EdgeID, nil
	}
	return "", fmt.Errorf("hosted offline transition requires one maintenance or quota recovery change")
}

func quotaHandoff(old, next OfflineEdge, signedAt time.Time) bool {
	if old.Reason != "quota_exhausted" || old.Recovery == nil || next.Recovery == nil {
		return false
	}
	recovery := *next.Recovery
	switch {
	case !old.Recovery.PassiveSince.IsZero():
		// Retire only an elapsed one-time authorization. Use the signed
		// predecessor's time so capture and later replay agree. Recurring
		// and provider controls cannot turn into network-only admission.
		if next.Reason == "network_unavailable" && recovery.QuotaReset == nil {
			reset := old.Recovery.QuotaReset
			if reset == nil || reset.Mode != "scheduled_reset" || reset.ResetAt.IsZero() || !old.TrialAuthorized(signedAt) {
				return false
			}
			next.Reason = old.Reason
		}
		recovery.QuotaReset = old.Recovery.QuotaReset
	case !recovery.PassiveSince.IsZero():
		recovery = *old.Recovery
	default:
		if old.Recovery.Capacity == nil || recovery.Capacity == nil || reflect.DeepEqual(old.Recovery.Capacity, recovery.Capacity) {
			return false
		}
		recovery.Capacity = old.Recovery.Capacity
		recovery.SuccessThreshold, recovery.FailureThreshold = old.Recovery.SuccessThreshold, old.Recovery.FailureThreshold
	}
	next.Recovery = &recovery
	return reflect.DeepEqual(old, next)
}

// OfflineHandoffHolds is shared by capture and signed publication replay.
// A changed or added hold always excludes its endpoint. Only explicit
// maintenance removal can drop a hold. Preserve every unrelated decision.
func OfflineHandoffHolds(prior model.PlatformArtifact, before, after []OfflineEdge) (previous, required []OfflineEdge, err error) {
	changed, err := hostedOfflineChange(before, after, prior.Provenance.SignedAt)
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

func validateHostedOfflineMembership(prior model.PlatformArtifact, candidate *model.PlatformArtifact, before, after []OfflineEdge) ([]OfflineEdge, error) {
	old, expected, err := OfflineHandoffHolds(prior, before, after)
	if err != nil || candidate == nil {
		return old, err
	}
	effective, err := PublicationOfflineHolds(*candidate, after)
	if err != nil {
		return nil, err
	}
	// Both lists are subsets of the exact same signed successor declaration.
	if !slices.EqualFunc(expected, effective, sameOfflineEdge) {
		return nil, fmt.Errorf("hosted handoff must enforce the declared change and preserve unrelated membership")
	}
	return effective, nil
}

func validateOfflinePolicyDelta(previous, next ProjectionPolicyInput) error {
	old, hold, err := singleOfflineChange(previous.OfflineEdges, next.OfflineEdges)
	if err != nil {
		return err
	}
	if hold.Recovery != nil && hold.Recovery.QuotaReset != nil && hold.Recovery.QuotaReset.ProviderSignature != "" && !reflect.DeepEqual(old, hold.pendingProviderHold()) {
		return fmt.Errorf("quota report requires the exact predecessor hold with a pinned provider key")
	}
	previous.Generation, next.Generation = "", ""
	previous.OfflineEdges, next.OfflineEdges = nil, nil
	if !reflect.DeepEqual(previous, next) {
		return fmt.Errorf("offline transition must preserve all other constraints")
	}
	return nil
}
