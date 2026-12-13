package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformsafety"
)

// ErrSafeRolloutServingPublicationPending means membership cannot yet be proved
// across an in-progress publication. Callers may wait, but must not use an
// unverified hold or an older publication to exclude an observer.
var ErrSafeRolloutServingPublicationPending = errors.New("offline rollout membership is waiting for verified serving publication")

// SafeRolloutServingMembershipError identifies the failed check without
// exposing artifact contents or foreign tenant traffic data in release logs.
type SafeRolloutServingMembershipError struct {
	Check string
}

func (e *SafeRolloutServingMembershipError) Error() string {
	return "offline rollout membership lacks verified serving publication evidence: " + e.Check
}

// SelectSafeRolloutServingEdges follows the exact verified serving publication.
// A draft or merely published producer hold cannot remove a rollout observer.
// The caller still proves fresh application traffic and zero old-Pod connections.
func (s *Store) SelectSafeRolloutServingEdges(nodes []model.EdgeNode) ([]model.EdgeNode, error) {
	return s.selectRolloutServingEdges(nodes, nil, nil)
}

func (s *Store) VerifiedRecoveryMember(nodes []model.EdgeNode, node model.EdgeNode, intent model.EdgeDNSAdmissionIntent) bool {
	selected, err := s.selectRolloutServingEdges(nodes, &node, &intent)
	if err != nil {
		return false
	}
	for _, retained := range selected {
		if retained.ID == node.ID && retained.EdgeGroupID == node.EdgeGroupID && retained.PublicIPv4 == node.PublicIPv4 && retained.PublicIPv6 == node.PublicIPv6 {
			return true
		}
	}
	return false
}

func recoveryPolicyMatches(parent model.PlatformArtifact, intent model.EdgeDNSAdmissionIntent) bool {
	return intent.InputArtifactID != "" && intent.InputDigest != "" && intent.ProducerReleaseID != "" &&
		parent.Metadata[platformproducer.DNSPolicyIDMetadata] == intent.InputArtifactID &&
		parent.Metadata[platformproducer.DNSPolicyDigestMetadata] == intent.InputDigest &&
		parent.Metadata[platformproducer.PolicyReleaseMetadata] == intent.ProducerReleaseID &&
		parent.Metadata[platformproducer.OfflineRecoveryMetadata] != ""
}

func (s *Store) selectRolloutServingEdges(nodes []model.EdgeNode, recovery *model.EdgeNode, intent *model.EdgeDNSAdmissionIntent) ([]model.EdgeNode, error) {
	parent, release, found, err := s.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, "global", model.PlatformArtifactReleaseChannelFull)
	if recovery != nil && (!found || intent == nil || !recoveryPolicyMatches(parent, *intent)) {
		return nil, &SafeRolloutServingMembershipError{Check: "recovery_policy_binding"}
	}
	if err != nil || !found {
		return nodes, err
	}
	sourceID := parent.Metadata[platformproducer.DNSPolicyIDMetadata]
	if sourceID == "" {
		return nodes, nil
	}
	source, err := s.GetPlatformArtifact(sourceID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, &SafeRolloutServingMembershipError{Check: "dns_policy_unavailable"}
		}
		return nil, fmt.Errorf("read offline rollout DNS policy: %w", err)
	}
	if source.Content["offline_edges"] == nil {
		if recovery != nil {
			return nil, &SafeRolloutServingMembershipError{Check: "recovery_declaration_missing"}
		}
		return nodes, nil
	}
	fail := func(check string) ([]model.EdgeNode, error) {
		return nil, &SafeRolloutServingMembershipError{Check: check}
	}
	trusted := func(a model.PlatformArtifact) bool {
		return a.Status == model.PlatformArtifactStatusValidated && s.VerifyPlatformArtifactIntegrity(a) == nil
	}
	lkg, err := s.GetPlatformLKG(model.PlatformArtifactKindReleaseSet, "global")
	if err != nil {
		return nil, err
	}
	if !trusted(parent) {
		return fail("release_set_integrity")
	}
	if !trusted(source) || source.ContentHash != parent.Metadata[platformproducer.DNSPolicyDigestMetadata] {
		return fail("dns_policy_integrity")
	}
	if release.Status != model.PlatformArtifactReleaseStatusActive || release.ArtifactID != parent.ID || release.Generation != parent.Generation || release.FencingToken <= 0 ||
		parent.CreatedByType != model.ActorTypeBootstrap || parent.CreatedByID != platformproducer.Actor || parent.Content["consumer_topology"] != nil || parent.Content["publication_role"] != nil {
		return fail("global_publication_identity")
	}
	// A new full publication becomes active before consumer ACKs establish its
	// LKG. This is expected during each canary step, not permission to omit any
	// observer. Keep waiting within the caller's existing deadline.
	if release.VerificationState == model.PlatformArtifactVerificationStateServingUnverified {
		return nil, fmt.Errorf("%w: active release %s is awaiting verification", ErrSafeRolloutServingPublicationPending, release.ID)
	}
	if release.VerificationState != model.PlatformArtifactVerificationStateVerified {
		return fail("publication_verification_state")
	}
	if lkg == nil || lkg.VerifiedByReleaseID != release.ID || lkg.ArtifactID != parent.ID {
		return nil, fmt.Errorf("%w: active release %s and LKG have not converged", ErrSafeRolloutServingPublicationPending, release.ID)
	}
	if decision := platformsafety.EvaluatePlatformLKGSnapshot(*lkg, parent, s.platformArtifactSigningKeyring(), time.Now().UTC()); !decision.Pass {
		checks := make([]string, 0, len(decision.Violations))
		for _, v := range decision.Violations {
			checks = append(checks, string(v.Invariant))
		}
		return fail("lkg_integrity/" + strings.Join(checks, ","))
	}
	selected, err := s.safeRolloutSignedDNSMembership(nodes, parent, source, recovery)
	if err != nil {
		return nil, err
	}
	// Do not return evidence assembled across a concurrent publication switch.
	_, current, found, err := s.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, "global", model.PlatformArtifactReleaseChannelFull)
	if err != nil {
		return nil, err
	}
	if !found || current.ID != release.ID || current.FencingToken != release.FencingToken || current.Status != release.Status || current.VerificationState != release.VerificationState {
		return nil, fmt.Errorf("%w: active publication changed while verifying membership", ErrSafeRolloutServingPublicationPending)
	}
	return selected, nil
}

// SelectContinuouslyExcludedRolloutEdges is limited to an ordinary producer
// full rollout that pins the still-valid verified rollback. The same new
// artifact must be active in gray. No node is excluded unless *both* possible
// configurations independently continue to exclude it.
func (s *Store) SelectContinuouslyExcludedRolloutEdges(nodes []model.EdgeNode) ([]model.EdgeNode, error) {
	const scope = "global"
	const kind = model.PlatformArtifactKindReleaseSet
	pending := ErrSafeRolloutServingPublicationPending
	parent, full, found, err := s.GetActivePlatformArtifact(kind, scope, model.PlatformArtifactReleaseChannelFull)
	if err != nil {
		return nil, err
	}
	if !found || !producerOwnsPublication(full) || full.ArtifactID != parent.ID || full.Generation != parent.Generation ||
		full.Status != model.PlatformArtifactReleaseStatusActive || full.FencingToken <= 0 ||
		full.VerificationState != model.PlatformArtifactVerificationStateServingUnverified {
		return nil, pending
	}
	_, gray, found, err := s.GetActivePlatformArtifact(kind, scope, model.PlatformArtifactReleaseChannelGray)
	if err != nil {
		return nil, err
	}
	if !found || !producerOwnsPublication(gray) || gray.Status != model.PlatformArtifactReleaseStatusActive ||
		gray.ArtifactID != parent.ID || gray.Generation != parent.Generation || gray.FencingToken <= 0 ||
		!gray.ReleasedAt.Before(full.ReleasedAt) {
		return nil, pending
	}
	lkg, err := s.GetPlatformLKG(kind, scope)
	if err != nil {
		return nil, err
	}
	if lkg == nil || lkg.ArtifactID == parent.ID || full.PinnedRollbackGeneration != lkg.Generation ||
		full.RollbackTargetGeneration != lkg.Generation || gray.PinnedRollbackGeneration != lkg.Generation {
		return nil, pending
	}
	verified, err := s.GetPlatformArtifactRelease(lkg.VerifiedByReleaseID)
	if err != nil {
		return nil, err
	}
	if !producerOwnsPublication(verified) || verified.ArtifactKind != kind || verified.ScopeKey != scope ||
		verified.Status != model.PlatformArtifactReleaseStatusSuperseded || verified.ReleaseChannel != model.PlatformArtifactReleaseChannelFull ||
		verified.ArtifactID != lkg.ArtifactID || verified.Generation != lkg.Generation || verified.FencingToken <= 0 ||
		verified.FencingToken >= full.FencingToken || verified.VerificationState != model.PlatformArtifactVerificationStateVerified ||
		verified.VerifiedLKGGeneration != lkg.Generation || verified.VerifiedAt == nil {
		return nil, pending
	}
	baseline, err := s.GetPlatformArtifact(lkg.ArtifactID)
	if err != nil {
		return nil, err
	}
	if !platformsafety.EvaluatePlatformLKGSnapshot(*lkg, baseline, s.platformArtifactSigningKeyring(), time.Now().UTC()).Pass {
		return nil, pending
	}
	readMembers := func(a model.PlatformArtifact) ([]model.EdgeNode, error) {
		if a.Status != model.PlatformArtifactStatusValidated || a.ArtifactKind != kind || a.ScopeKey != scope ||
			a.CreatedByType != model.ActorTypeBootstrap || a.CreatedByID != platformproducer.Actor ||
			a.Content["consumer_topology"] != nil || a.Content["publication_role"] != nil || s.VerifyPlatformArtifactIntegrity(a) != nil {
			return nil, pending
		}
		source, err := s.GetPlatformArtifact(a.Metadata[platformproducer.DNSPolicyIDMetadata])
		if err != nil {
			return nil, err
		}
		if source.Status != model.PlatformArtifactStatusValidated || source.ContentHash != a.Metadata[platformproducer.DNSPolicyDigestMetadata] || s.VerifyPlatformArtifactIntegrity(source) != nil {
			return nil, pending
		}
		return s.safeRolloutSignedDNSMembership(nodes, a, source, nil)
	}
	oldMembers, err := readMembers(baseline)
	if err != nil {
		return nil, err
	}
	newMembers, err := readMembers(parent)
	if err != nil {
		return nil, err
	}
	// The union retains every node still used by either serving configuration.
	members := make(map[string]bool, len(nodes))
	for _, list := range [][]model.EdgeNode{oldMembers, newMembers} {
		for _, n := range list {
			members[n.ID] = true
		}
	}
	out := make([]model.EdgeNode, 0, len(members))
	for _, n := range nodes {
		if members[n.ID] {
			out = append(out, n)
		}
	}
	for _, snapshot := range []model.PlatformArtifactRelease{full, gray} {
		_, actual, found, err := s.GetActivePlatformArtifact(kind, scope, snapshot.ReleaseChannel)
		if err != nil {
			return nil, err
		}
		if !found || actual.ID != snapshot.ID || actual.FencingToken != snapshot.FencingToken ||
			actual.VerificationState != snapshot.VerificationState {
			return nil, pending
		}
	}
	if current, err := s.GetPlatformLKG(kind, scope); err != nil {
		return nil, err
	} else if current == nil || current.VerifiedByReleaseID != lkg.VerifiedByReleaseID || current.ArtifactID != lkg.ArtifactID {
		return nil, pending
	}
	return out, nil
}

func (s *Store) safeRolloutSignedDNSMembership(nodes []model.EdgeNode, parent, source model.PlatformArtifact, recovery *model.EdgeNode) ([]model.EdgeNode, error) {
	fail := func(check string) ([]model.EdgeNode, error) {
		return nil, &SafeRolloutServingMembershipError{Check: check}
	}
	trusted := func(a model.PlatformArtifact) bool {
		return a.Status == model.PlatformArtifactStatusValidated && s.VerifyPlatformArtifactIntegrity(a) == nil
	}
	authorityRelease, err := s.GetPlatformArtifactRelease(parent.Metadata[platformproducer.PolicyReleaseMetadata])
	if err != nil {
		return fail("producer_policy_release_unavailable")
	}
	authority, err := s.GetPlatformArtifact(authorityRelease.ArtifactID)
	if err != nil || !trusted(authority) || authorityRelease.ArtifactKind != model.PlatformArtifactKindPolicySnapshot || authorityRelease.ScopeKey != platformproducer.Scope || authorityRelease.ReleaseChannel != model.PlatformArtifactReleaseChannelShadow || authorityRelease.FencingToken <= 0 || authority.Generation != authorityRelease.Generation {
		return fail("producer_policy_release_integrity")
	}
	producer, err := platformproducer.Decode(authority)
	if err != nil || producer.TargetScope != "global" || producer.PublicationRole != "" || producer.Mode != "serving" || producer.DNSPolicyArtifactID != source.ID || producer.DNSPolicyDigest != source.ContentHash || producer.StaticIntentArtifactID != parent.Metadata[platformproducer.StaticIntentIDMetadata] || producer.StaticIntentDigest != parent.Metadata[platformproducer.StaticIntentDigestMetadata] {
		return fail("producer_policy_binding")
	}
	static, err := s.GetPlatformArtifact(producer.StaticIntentArtifactID)
	if err != nil || !trusted(static) || static.ContentHash != producer.StaticIntentDigest {
		return fail("static_intent_integrity")
	}
	intent, err := platformproducer.DecodeStaticIntent(static)
	if err != nil {
		return fail("static_intent_decode")
	}
	policy, err := platformproducer.DecodeProjectionPolicy(source, intent.Consumers, producer.HostedZoneTemplates)
	if err != nil {
		return fail("dns_projection_policy_decode")
	}
	if recovery != nil {
		declared := false
		for _, hold := range policy.OfflineEdges {
			if hold.EdgeID == recovery.ID && hold.EdgeGroupID == recovery.EdgeGroupID && hold.PublicIPv4 == recovery.PublicIPv4 {
				declared = true
				break
			}
		}
		if !declared {
			return fail("recovery_declaration_missing")
		}
	}
	if len(policy.OfflineEdges) == 0 {
		return nodes, nil
	}
	if _, err := platformproducer.EffectiveOfflineHolds(nodes, policy.OfflineEdges, nil, parent.Provenance.SignedAt); err != nil {
		return fail("offline_inventory_identity")
	}
	policy.OfflineEdges, err = platformproducer.PublicationOfflineHolds(parent, policy.OfflineEdges)
	if err != nil {
		return fail("pinned_offline_recovery")
	}
	ids, ok := parent.Content["artifact_ids"].([]any)
	kinds, kindsOK := parent.Content["artifact_kinds"].([]any)
	if !ok || !kindsOK || len(ids) != len(kinds) {
		return fail("publication_child_list")
	}
	dnsFound := false
	for i, id := range ids {
		if kinds[i] != model.PlatformArtifactKindDNSAnswerBundle {
			continue
		}
		id, ok := id.(string)
		if !ok || dnsFound {
			return fail("dns_bundle_reference")
		}
		dns, err := s.GetPlatformArtifact(id)
		if err != nil || dns.ArtifactKind != model.PlatformArtifactKindDNSAnswerBundle || dns.ScopeKey != "global" || !trusted(dns) {
			return fail("dns_bundle_integrity")
		}
		if check := safeRolloutDNSMembershipCheck(dns, policy.OfflineEdges, recovery); check != "" {
			return fail(check)
		}
		dnsFound = true
	}
	if !dnsFound {
		return fail("dns_bundle_missing")
	}
	return platformproducer.SelectDNSCandidateEndpoints(nodes, policy.OfflineEdges)
}

func safeRolloutDNSOfflineExclusionCheck(artifact model.PlatformArtifact, holds []platformproducer.OfflineEdge) string {
	return safeRolloutDNSMembershipCheck(artifact, holds, nil)
}

func safeRolloutDNSMembershipCheck(artifact model.PlatformArtifact, holds []platformproducer.OfflineEdge, recovery *model.EdgeNode) string {
	var plan *platformconfig.DNSReadinessPlan
	raw, err := json.Marshal(artifact.Content["readiness_plan"])
	if err != nil || json.Unmarshal(raw, &plan) != nil || plan == nil || len(plan.Records) == 0 || len(plan.Probes) == 0 {
		return "dns_readiness_plan_unavailable"
	}
	if platformproducer.ValidateOfflineEdges(holds) != nil {
		return "offline_declaration_invalid"
	}
	if recovery != nil && !recoveryTargetPresent(plan, *recovery) {
		return "recovery_target_missing"
	}
	if targetsOfflineEdge(plan, holds) {
		return "dns_readiness_offline_exclusion"
	}
	return ""
}

func targetsOfflineEdge(plan *platformconfig.DNSReadinessPlan, holds []platformproducer.OfflineEdge) bool {
	if len(holds) == 0 {
		return false
	}
	ids, addresses := make(map[string]bool, len(holds)), make(map[string]bool, len(holds))
	for _, hold := range holds {
		ids[hold.EdgeID], addresses[hold.PublicIPv4] = true, true
	}
	matches := func(id, address string) bool {
		if ids[id] || addresses[address] {
			return true
		}
		host, _, _ := net.SplitHostPort(address)
		return addresses[host]
	}
	for _, probe := range plan.Probes {
		if matches(probe.EdgeID, probe.Address) {
			return true
		}
	}
	for _, record := range plan.Records {
		for _, target := range record.Targets {
			if matches(target.EdgeID, target.Address) {
				return true
			}
		}
	}
	return false
}

func recoveryTargetPresent(plan *platformconfig.DNSReadinessPlan, node model.EdgeNode) bool {
	if node.ID == "" || node.EdgeGroupID == "" || node.PublicIPv4 == "" {
		return false
	}
	matches := func(id, group, address string) bool {
		return id == node.ID && group == node.EdgeGroupID && address == node.PublicIPv4
	}
	probes := make(map[string]bool)
	for _, probe := range plan.Probes {
		if probe.StaticEdge == nil && probe.ID != "" && matches(probe.EdgeID, probe.EdgeGroupID, probe.Address) {
			probes[probe.ID] = true
		}
	}
	for _, record := range plan.Records {
		for _, target := range record.Targets {
			if matches(target.EdgeID, target.EdgeGroupID, target.Address) {
				for _, id := range target.ProbeIDs {
					if probes[id] {
						return true
					}
				}
			}
		}
	}
	return false
}
