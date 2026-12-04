package api

import (
	"context"

	"fugue/internal/model"
	"fugue/internal/platformproducer"
	"fugue/internal/platformproducer/offlinerecovery"
	"fugue/internal/platformsafety"
)

func (s *Server) offlineRecoveryReconciler() offlinerecovery.Reconciler {
	return offlinerecovery.Reconciler{
		ActivePolicy: func(ctx context.Context) (model.PlatformArtifact, bool, error) {
			artifact, _, found, err := s.store.GetActivePlatformArtifactWithReaderContext(ctx, model.PlatformArtifactKindPolicySnapshot, platformproducer.Scope, "shadow", nil)
			return artifact, found, err
		},
		Artifact: s.store.GetPlatformArtifactContext,
		VerifyArtifact: func(artifact model.PlatformArtifact) bool {
			return s.store.VerifyPlatformArtifactIntegrity(artifact) == nil && platformsafety.EvaluateArtifactIntegrity(artifact, s.bundleKeyring()).Pass
		},
		StaticIntent: s.loadStaticPlatformIntentContext,
		EdgeNode: func(_ context.Context, id string) (model.EdgeNode, error) {
			node, _, err := s.store.GetEdgeNode(id)
			return node, err
		},
		RouteServingCapable: edgeNodeRouteServingCapable,
		ReadCode:            s.readOfflineCode,
		ClassifyCodeFailure: func(err error) offlinerecovery.ProbeResult {
			return offlineRecoveryProbeResult(capacityCodeFailureResult(err))
		},
		ProbeRoute: s.offlineEdgeRecoveryProbe,
		ProbeCapacity: func(ctx context.Context, hold platformproducer.OfflineEdge, holds []platformproducer.OfflineEdge) offlinerecovery.ProbeResult {
			return offlineRecoveryProbeResult(s.probeCapacityRecovery(ctx, hold, holds))
		},
		ExternalCapacity: externalCapacityRecoveryEnabled(),
		Checkpoints:      s.store,
		Log:              s.log,
	}
}

func offlineRecoveryProbeResult(result capacityRecoveryResult) offlinerecovery.ProbeResult {
	return offlinerecovery.ProbeResult{CodeDetail: result.codeDetail, CodePlan: result.codePlan, Evidence: result.evidence, ValidUntil: result.validUntil, Reason: result.reason}
}

func (s *Server) runOfflineEdgeRecovery(ctx context.Context) {
	s.offlineRecoveryReconciler().Run(ctx, s.store.WithPlatformOfflineRecovery)
}

func (s *Server) reconcileOfflineEdgeRecovery(ctx context.Context, policy platformproducer.Policy) error {
	return s.offlineRecoveryReconciler().Reconcile(ctx, policy)
}
