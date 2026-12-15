package api

import (
	"context"
	"errors"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/store"
)

// Order delivery inside the existing signed cohort. No new assignment,
// expectation, publication or heartbeat is created here. The caller repeats
// the active release and immutable expected-set reads after these checks.
func (s *Server) routeDispatch(ctx context.Context, group string, next model.EdgeRouteIntentSnapshot, reads []store.PlatformInputReadSelection, read func(string) (model.PlatformArtifact, error)) (platformconfig.RouteTransition, error) {
	b := next.TrafficRelease
	if b == nil || b.ScopeKey != "global" || b.ReleaseChannel != model.PlatformArtifactReleaseChannelGray || b.EvidenceExpiresUnixUS != 0 {
		return platformconfig.RouteTransition{Reason: platformconfig.OutsideStagedRollout}, nil
	}
	previous, full, found, err := s.store.GetActivePlatformArtifactWithReaderContext(ctx, model.PlatformArtifactKindReleaseSet, b.ScopeKey, model.PlatformArtifactReleaseChannelFull, read)
	if err != nil {
		return platformconfig.RouteTransition{}, err
	}
	if !found || full.VerificationState != model.PlatformArtifactVerificationStateVerified || previous.ID == b.ReleaseSetID {
		return platformconfig.RouteTransition{Reason: platformconfig.NoDistinctPredecessor}, nil
	}
	if _, bounded := previous.Metadata[platformconfig.AppVersionPublicationMetadata]; bounded {
		return platformconfig.RouteTransition{Reason: platformconfig.BoundedPublication}, nil
	}
	if full.Status != model.PlatformArtifactReleaseStatusActive || full.ArtifactID != previous.ID || s.store.VerifyPlatformArtifactIntegrity(previous) != nil || !validateReleaseSetReferences(previous, read).Pass {
		return platformconfig.RouteTransition{}, errTrafficSourceChanged
	}
	child := func(parent model.PlatformArtifact, kind string) (model.PlatformArtifact, error) {
		a, e := consumerAssignmentChild(parent, kind, read)
		if e != nil || a.ScopeKey != b.ScopeKey || s.store.VerifyPlatformArtifactIntegrity(a) != nil {
			return model.PlatformArtifact{}, errTrafficSourceChanged
		}
		return a, nil
	}
	priorRoute, err := child(previous, model.PlatformArtifactKindEdgeRouteBundle)
	if err != nil {
		return platformconfig.RouteTransition{}, err
	}
	before, err := platformconfig.ProjectRouteArtifact(priorRoute)
	if err != nil {
		return platformconfig.RouteTransition{}, err
	}
	// Most publications only renew observations. Avoid decoding two DNS
	// payloads (and querying live backends) on this high frequency path.
	transition := platformconfig.EvaluateTransition(before, next)
	if transition.Reason != platformconfig.DeploymentReplacement {
		return transition, nil
	}
	priorDNS, err := child(previous, model.PlatformArtifactKindDNSAnswerBundle)
	if err != nil {
		return platformconfig.RouteTransition{}, err
	}
	parent, err := read(b.ReleaseSetID)
	if err != nil {
		return platformconfig.RouteTransition{}, err
	}
	candidate, err := child(parent, model.PlatformArtifactKindDNSAnswerBundle)
	if err != nil {
		return platformconfig.RouteTransition{}, err
	}
	oldDNS, err := platformconfig.DecodeDNSArtifact(priorDNS)
	if err != nil {
		return platformconfig.RouteTransition{}, err
	}
	newDNS, err := platformconfig.DecodeDNSArtifact(candidate)
	if err != nil {
		return platformconfig.RouteTransition{}, err
	}
	transition = transition.WithDNS(group, full.ID, oldDNS, newDNS)
	if transition.Reason != platformconfig.DNSAdoptionPending {
		return transition, nil
	}
	// Waiting for Worker or TLS convergence here would include the very reader
	// being held. Full promotion separately checks all three complete sets.
	for _, selection := range reads {
		if selection.ArtifactID != candidate.ID {
			continue
		}
		converged, err := s.routeDNSConverged(ctx, selection.ExpectedConsumerSetID, b, candidate, read)
		if err != nil {
			return platformconfig.RouteTransition{}, err
		}
		return transition.ObserveDNS(converged), nil
	}
	return platformconfig.RouteTransition{}, errors.New("missing DNS expectation for route dispatch")
}

func (s *Server) routeDNSConverged(ctx context.Context, setID string, b *model.TrafficReleaseBinding, candidate model.PlatformArtifact, read func(string) (model.PlatformArtifact, error)) (bool, error) {
	set, err := s.store.GetPlatformExpectedConsumerSetContext(ctx, setID)
	if err != nil {
		return false, err
	}
	if set.ArtifactReleaseID != b.ReleaseID || set.ReleaseSetID != b.ReleaseSetID || set.ArtifactKind != model.PlatformArtifactKindDNSAnswerBundle || set.ExpectedGeneration != candidate.Generation || !set.RequiresConsumers || set.RequiredCardinality < 1 {
		return false, errTrafficSourceChanged
	}
	consumers, err := s.store.ListPlatformConsumers(set.ArtifactKind, set.ScopeKey)
	if err != nil {
		return false, err
	}
	binding := s.platformConvergenceBindingWithReader(set, read)
	if binding == nil || binding.FencingToken != b.FencingToken || binding.ReleaseChannel != b.ReleaseChannel {
		return false, errTrafficSourceChanged
	}
	return s.evaluateLiveConsumerConvergence(ctx, set, consumers, binding).Pass, nil
}
