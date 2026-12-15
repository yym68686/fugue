package api

import (
	"context"
	"fmt"
	"slices"
	"time"

	"fugue/internal/api/internal/dynamicquality"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformsafety"
)

func (s *Server) rememberProducerQualityPlan(policy platformproducer.Policy, projection platformIntentProjectionResponse) {
	if policy.InputSource == platformproducer.DNSProducerInputSource {
		return
	}
	query := projection.Policy.DNSQueryPolicy
	if projection.Intent.Scope != policy.TargetScope || projection.Policy.Scope != policy.TargetScope || query == nil || query.DynamicQuality == nil || projection.RuntimeSnapshot.CapturedAt == nil {
		return
	}
	source := *query
	dynamic := *query.DynamicQuality
	dynamic.Comparison = projection.qualityComparison
	source.DynamicQuality = &dynamic
	jobs, _, err := dynamicQualityRoutes(projection, source)
	if err != nil {
		return
	}
	binding, err := platformconfig.Digest(policy)
	if err != nil {
		return
	}
	captured := *projection.RuntimeSnapshot.CapturedAt
	now := time.Now().UTC()
	s.dynamicQuality.RememberPlan(policy.TargetScope, binding, captured, now,
		time.Duration(query.DynamicQuality.Policy.EvidenceMaxAgeSeconds)*time.Second,
		jobs, projection.RuntimeSnapshot.DNSConsumers, newDynamicQualityContextReader(projection, jobs))
}

func (s *Server) pendingProducerQualityPlan(policy platformproducer.Policy, now time.Time) *dynamicquality.Plan {
	binding, err := platformconfig.Digest(policy)
	if err != nil {
		return nil
	}
	return s.dynamicQuality.PendingPlan(policy.TargetScope, binding, now)
}

// Advance observations during rollout waits without invoking the compiler's
// business-readiness or explicit publication gates. The plan comes only from a
// prior producer capture and is bounded by the signed evidence freshness limit.
// New configuration, missing/revoked artifacts and expired plans cannot reuse it.
func (s *Server) refreshPendingProducerQuality(ctx context.Context, policy platformproducer.Policy) error {
	if policy.InputSource == platformproducer.DNSProducerInputSource {
		return nil
	}
	if policy.DNSPolicyArtifactID == "" || policy.Serving == nil || policy.Serving.SinglePublication {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	a, err := s.store.GetPlatformArtifactReadOnlyContext(ctx, policy.DNSPolicyArtifactID)
	if err != nil {
		return err
	}
	if a.ID != policy.DNSPolicyArtifactID || a.ContentHash != policy.DNSPolicyDigest || a.Status != model.PlatformArtifactStatusValidated || s.store.VerifyPlatformArtifactIntegrity(a) != nil || !platformsafety.EvaluateArtifactIntegrity(a, s.bundleKeyring()).Pass {
		return fmt.Errorf("pending quality DNS policy reference is not trusted")
	}
	static, err := s.loadStaticPlatformIntent(policy.StaticIntentArtifactID, policy.StaticIntentDigest)
	if err != nil {
		return err
	}
	input, err := platformproducer.DecodeProjectionPolicy(a, static.Consumers, policy.HostedZoneTemplates)
	if err != nil {
		return err
	}
	if err = platformproducer.ValidatePinnedSources(policy, static, &input); err != nil {
		return err
	}
	if input.DNSQueryPolicy == nil || input.DNSQueryPolicy.DynamicQuality == nil {
		return nil
	}
	now := time.Now().UTC()
	plan := s.pendingProducerQualityPlan(policy, now)
	if plan == nil {
		return nil
	}
	quality := *input.DNSQueryPolicy.DynamicQuality
	if model.IsContinuityPhysicalNetworkPolicy(quality.Policy.Version) {
		ctx, err = s.prepareHistoricalQualityContext(ctx, policy.TargetScope)
		if err != nil {
			return err
		}
		// Preparation can be slow on a cold process. Do not extend a frozen
		// plan's lifetime just because its compiler-input index is now warm.
		if s.pendingProducerQualityPlan(policy, time.Now().UTC()) == nil {
			return nil
		}
	}
	var nodes []model.DNSNode
	if static.AuthorityCellID != "" {
		_, nodes, err = s.captureCellEndpoints(ctx, static)
	} else {
		nodes, err = s.store.ListDNSNodes("")
		if err == nil {
			var policies []model.ClusterNodePolicyStatus
			policies, err = s.loadClusterNodePolicyStatuses(ctx, platformProducerPrincipal())
			if err == nil {
				nodes = activeDNSNodesForPolicy(nodes, policies)
			}
		}
	}
	if err != nil {
		return err
	}
	// ObservedAt describes this new inventory read. Never renew the timestamp
	// of an old endpoint, or redirect a frozen job to a changed physical owner.
	consumers := freshProducerQualityConsumers(plan.Consumers(), nodes, time.Now().UTC())
	work, release := s.scheduleDynamicQuality(ctx, plan.Jobs(), quality)
	defer release()
	contextFor := func(job dynamicQualityJob) (string, error) {
		digest := plan.ContextFor(job.Key)
		if digest == "" {
			return "", fmt.Errorf("pending quality observation has no frozen context")
		}
		return digest, nil
	}
	completed, exhausted := s.refreshDynamicQualityBatch(ctx, work, quality, consumers, contextFor)
	if s.log != nil {
		s.log.Printf("platform producer pending quality refreshed scope=%s queries=%d scheduled=%d refreshed=%d budget_exhausted=%t", policy.TargetScope, plan.JobCount(), len(work), completed, exhausted)
	}
	return ctx.Err()
}

func freshProducerQualityConsumers(expected []platformconfig.DNSConsumerObservation, nodes []model.DNSNode, now time.Time) []platformconfig.DNSConsumerObservation {
	same := func(a, b platformconfig.DNSConsumerObservation) bool {
		return a.NodeID == b.NodeID && a.EdgeGroupID == b.EdgeGroupID && slices.Equal(a.A, b.A) && slices.Equal(a.AAAA, b.AAAA)
	}
	current := map[string]platformconfig.DNSConsumerObservation{}
	ambiguous := map[string]bool{}
	for _, node := range nodes {
		value := platformconfig.DNSConsumerObservation{NodeID: firstNonEmpty(node.PhysicalNodeID, node.ID), EdgeGroupID: node.EdgeGroupID, ObservedAt: now}
		if node.PublicIPv4 != "" {
			value.A = []string{node.PublicIPv4}
		}
		if node.PublicIPv6 != "" {
			value.AAAA = []string{node.PublicIPv6}
		}
		if previous, found := current[value.NodeID]; found && !same(previous, value) {
			ambiguous[value.NodeID] = true
		}
		current[value.NodeID] = value
	}
	result := []platformconfig.DNSConsumerObservation{}
	for _, before := range expected {
		if value, found := current[before.NodeID]; found && !ambiguous[before.NodeID] && same(before, value) {
			result = append(result, value)
		}
	}
	return result
}
