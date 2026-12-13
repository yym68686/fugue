package api

import (
	"context"
	"errors"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformproducer"
	"fugue/internal/platformsafety"
	"fugue/internal/store"
)

func observeEdgeNodeInventory(node model.EdgeNode, now time.Time) *model.EdgeNodeInventoryObservation {
	observation := &model.EdgeNodeInventoryObservation{
		EvaluatedAt: now.UTC(), ObservedAt: latestNodeActivity(node.LastHeartbeatAt, node.LastSeenAt),
		AdmissionAllowsDNS: edgeNodeDNSEligible(node), RouteStatePresent: edgeNodeHasRouteState(node),
		TLSStatePresent: edgeNodeTLSReadyForDNS(node), RouteProofStatus: "not_evaluated",
	}
	if observation.ObservedAt != nil {
		until := observation.ObservedAt.Add(platformNodeHeartbeatStaleAfter)
		observation.FreshUntil = &until
		observation.HeartbeatFresh = !observation.ObservedAt.After(now) && edgeNodeHeartbeatFresh(node, now)
	}
	switch {
	case observation.ObservedAt == nil:
		observation.Reason = "observations_missing"
	case observation.ObservedAt.After(now):
		observation.Reason = "observation_from_future"
	case !observation.HeartbeatFresh:
		observation.Reason = "heartbeat_stale"
	case node.Draining || edgeNodeEffectiveCanaryState(node) == model.EdgeCanaryStateDrained:
		observation.Reason = "draining"
	case !observation.AdmissionAllowsDNS:
		observation.Reason = "admission_rejected"
	case !edgeNodeRouteServingCapable(node, now):
		observation.Reason = "node_unhealthy"
	case !observation.RouteStatePresent:
		observation.Reason = "route_state_missing"
	case !observation.TLSStatePresent:
		observation.Reason = "tls_state_missing"
	default:
		observation.Eligible = true
		observation.Reason = "inventory_checks_passed"
	}
	return observation
}

func (s *Server) observeGlobalDNSAdmission(now time.Time) (model.EdgeDNSAdmissionIntent, []platformproducer.OfflineEdge) {
	result := model.EdgeDNSAdmissionIntent{EvaluatedAt: now.UTC(), Scope: "global", State: "unavailable", ServingEvidence: "not_evaluated"}
	policy, release, found, err := s.store.GetActivePlatformArtifact(model.PlatformArtifactKindPolicySnapshot, platformproducer.Scope, "shadow")
	if err != nil {
		return result, nil
	}
	if !found {
		result.State = "not_configured"
		return result, nil
	}
	trusted := func(artifact model.PlatformArtifact) bool {
		return artifact.Status == model.PlatformArtifactStatusValidated && s.store.VerifyPlatformArtifactIntegrity(artifact) == nil && platformsafety.EvaluateArtifactIntegrity(artifact, s.bundleKeyring()).Pass
	}
	producer, err := platformproducer.Decode(policy)
	if err != nil || !trusted(policy) || producer.TargetScope != "global" || producer.Mode != "serving" || release.ArtifactID != policy.ID || release.Generation != policy.Generation || release.FencingToken <= 0 || release.Status != model.PlatformArtifactReleaseStatusActive {
		return result, nil
	}
	result.ProducerPolicyID, result.ProducerReleaseID, result.ProducerFencingToken = policy.ID, release.ID, release.FencingToken
	input, err := s.store.GetPlatformArtifactReadOnly(producer.DNSPolicyArtifactID)
	if err != nil || !trusted(input) || input.ContentHash != producer.DNSPolicyDigest {
		return result, nil
	}
	cacheKey, canCache := globalDNSAdmissionOfflineKey(policy, input, producer.StaticIntentArtifactID, producer.StaticIntentDigest)
	if canCache {
		if staticArt, statErr := s.store.GetPlatformArtifactReadOnly(producer.StaticIntentArtifactID); statErr == nil &&
			staticArt.ID == producer.StaticIntentArtifactID &&
			staticArt.Status == model.PlatformArtifactStatusValidated &&
			(producer.StaticIntentDigest == "" || staticArt.ContentHash == producer.StaticIntentDigest) &&
			s.store.VerifyPlatformArtifactIntegrity(staticArt) == nil &&
			platformsafety.EvaluateArtifactIntegrity(staticArt, s.bundleKeyring()).Pass {
			if cachedEdges, hit := lookupGlobalDNSAdmissionOfflineEdges(cacheKey); hit {
				result.InputArtifactID, result.InputDigest, result.State = input.ID, input.ContentHash, "allowed"
				return result, cachedEdges
			}
		}
	}
	static, err := s.loadStaticPlatformIntent(producer.StaticIntentArtifactID, producer.StaticIntentDigest)
	if err != nil {
		return result, nil
	}
	declaration, err := platformproducer.DecodeProjectionPolicy(input, static.Consumers, producer.HostedZoneTemplates)
	if err != nil {
		return result, nil
	}
	if canCache {
		storeGlobalDNSAdmissionOfflineEdges(cacheKey, declaration.OfflineEdges)
	}
	result.InputArtifactID, result.InputDigest, result.State = input.ID, input.ContentHash, "allowed"
	return result, declaration.OfflineEdges
}

// Preserve declaration order, including conflicting entries. Admission and
// recovery consult different fields of the first applicable declaration.
func indexOfflineHolds(holds []platformproducer.OfflineEdge) map[string][]platformproducer.OfflineEdge {
	if len(holds) == 0 {
		return nil
	}
	byID := make(map[string][]platformproducer.OfflineEdge, len(holds))
	for i := range holds {
		id := holds[i].EdgeID
		if prev := byID[id]; prev != nil {
			byID[id] = append(prev, holds[i])
		} else {
			// Cap the slice so appending a duplicate cannot overwrite its neighbor.
			byID[id] = holds[i : i+1 : i+1]
		}
	}
	return byID
}

func dnsAdmissionForNode(node model.EdgeNode, state model.EdgeDNSAdmissionIntent, holds []platformproducer.OfflineEdge) *model.EdgeDNSAdmissionIntent {
	if state.State != "allowed" {
		return &state
	}
	for _, hold := range holds {
		if hold.EdgeID != node.ID {
			continue
		}
		state.State, state.Reason, state.ExpectedRecoveryDate = "suspended", hold.Reason, hold.ExpectedRecoveryDate
		if hold.EdgeGroupID != node.EdgeGroupID || hold.PublicIPv4 != node.PublicIPv4 {
			state.State = "identity_conflict"
		}
		break
	}
	return &state
}

func (s *Server) observeEdgeNode(node model.EdgeNode, now time.Time) *model.EdgeNodeInventoryObservation {
	observation := observeEdgeNodeInventory(node, now)
	intent, holds := s.observeGlobalDNSAdmission(now)
	observation.DNSAdmissionIntent = dnsAdmissionForNode(node, intent, holds)
	s.observeOfflineRecovery(node, observation.DNSAdmissionIntent, holds, now)
	return observation
}

// A policy hold alone is not serving evidence. Use the exact verified full
// or prove the exclusion on both sides of a fenced release transition.
func (s *Server) observeVerifiedDNSExclusion(node model.EdgeNode, observation *model.EdgeNodeInventoryObservation) {
	intent := observation.DNSAdmissionIntent
	if intent == nil || intent.State != "suspended" && !(intent.State == "allowed" && (intent.RecoveryState == "recovering" || intent.RecoveryState == "ready")) {
		return
	}
	nodes, _, err := s.store.ListEdgeNodes("")
	if err != nil {
		return
	}
	found := false
	for _, n := range nodes {
		if n.ID == node.ID {
			if n.EdgeGroupID != node.EdgeGroupID || n.PublicIPv4 != node.PublicIPv4 {
				return
			}
			found = true
		}
	}
	if !found {
		return
	}
	if intent.State == "allowed" {
		if s.store.VerifiedRecoveryMember(nodes, node, *intent) {
			intent.ServingEvidence = "included_in_verified_full"
		}
		return
	}
	selected, err := s.store.SelectSafeRolloutServingEdges(nodes)
	evidence := "excluded_from_verified_full"
	if errors.Is(err, store.ErrSafeRolloutServingPublicationPending) {
		selected, err = s.store.SelectContinuouslyExcludedRolloutEdges(nodes)
		evidence = "excluded_across_full_transition"
	}
	if err != nil {
		return
	}
	for _, retained := range selected {
		if retained.ID == node.ID {
			return
		}
	}
	intent.ServingEvidence = evidence
}

func (s *Server) observeOfflineRecovery(node model.EdgeNode, intent *model.EdgeDNSAdmissionIntent, holds []platformproducer.OfflineEdge, now time.Time) {
	s.observeOfflineRecoveryChecked(node, intent, holds, now, s.store.RetiredPlatformConsumerTargets)
}

func (s *Server) observeOfflineRecoveryChecked(node model.EdgeNode, intent *model.EdgeDNSAdmissionIntent, holds []platformproducer.OfflineEdge, now time.Time, lookup func(context.Context, []store.PlatformConsumerRetirementTarget) (map[store.PlatformConsumerRetirementTarget]bool, error)) {
	if intent.State != "suspended" {
		return
	}
	for _, hold := range holds {
		if hold.EdgeID != node.ID || hold.Recovery == nil {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		o, err := s.readOfflineRecovery(ctx, hold)
		intent.RecoveryState = "probing"
		if err != nil {
			intent.RecoveryState = "unavailable"
			return
		}
		if !o.LastAttempt.IsZero() {
			intent.RecoveryLastProbeAt = &o.LastAttempt
		}
		o = o.ForPublication(hold, now)
		if o.Penalty != nil {
			intent.RecoveryFailureStreak = o.Penalty.Streak
			intent.RecoverySuspendedUntil = &o.Penalty.Until
			if o.Penalty.Suspended(now) {
				intent.RecoveryState = "cooldown"
			}
		}
		if hold.Reason == "quota_exhausted" && !hold.Recovery.PassiveSince.IsZero() && !hold.TrialAuthorized(now) && !o.Admitted {
			intent.RecoveryState = "quota_blocked"
		}
		intent.RecoveryLastResult = o.LastResult
		if !o.LastSuccess.IsZero() {
			at := o.LastSuccess
			intent.RecoveryLastSuccessAt = &at
			if hold.Recovery.Capacity != nil && hold.Recovery.Capacity.Version == platformproducer.CapacityContinuityVersion {
				until := at.Add(time.Duration(hold.Recovery.Capacity.RetainAdmissionSeconds) * time.Second)
				intent.RecoveryRetainUntil = &until
				if o.Admitted && now.After(until) {
					intent.RecoveryState = "retention_expired"
				}
			}
		}
		intent.RecoveryCodeDetail, intent.RecoveryCodePlan = o.CodeDetail, o.CodePlan
		if o.Capacity != nil {
			intent.RecoveryCapacityBytesPerSecond = o.Capacity.BytesPerSecond
			intent.RecoveryCapacityElapsedMilliseconds = o.Capacity.ElapsedMilliseconds
			intent.RecoveryCapacityEvidenceDigest = o.Capacity.ReportDigest
		}
		codeCtx, cancelCode := context.WithTimeout(context.Background(), 3*time.Second)
		ready := s.offlineRecoveryReady(codeCtx, hold, o, node, now)
		cancelCode()
		if ready {
			targets, err := offlineEdgeRouteEnrollments(hold)
			if err != nil {
				intent.RecoveryState = "unavailable"
				return
			}
			lookupCtx, cancelLookup := context.WithTimeout(context.Background(), time.Second)
			retired, err := lookup(lookupCtx, targets[:])
			cancelLookup()
			if err != nil {
				intent.RecoveryState = "unavailable"
				return
			}
			if len(retired) > 0 {
				intent.RecoveryState = "enrollment_retired"
				return
			}
			intent.State, intent.Reason, intent.RecoveryState = "allowed", "", "ready"
			if o.Trial {
				intent.RecoveryState = "recovering"
				return
			}
			if o.ReviewOverdue(hold, now) {
				intent.RecoveryState = "review_overdue"
			}
		}
		return
	}
}
