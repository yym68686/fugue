package releaseguardian

import (
	"context"
	"reflect"
	"sync"
	"time"

	"fugue/internal/edgegroupfront"
	"fugue/internal/productioncontrol"
	"fugue/internal/releaseguardian/participation"
	"fugue/internal/routeprobe"
)

type participationRouteProbe func(ctx context.Context, host, path, address, state string, timeout time.Duration) (routeprobe.Proof, error)

func observeParticipationRoutes(ctx context.Context, member productioncontrol.ParticipationMember, service *participation.ServingServiceObservation,
	recovery participation.RecoveryObservation, probe participationRouteProbe) *participation.RecoveryRouteObservations {
	target, reference := recovery.Target, recovery.Reference
	if service == nil || target == nil || !target.WorkerCommitted || target.FrontSelection != frontMatchesCommitted ||
		target.DurableActivation.Status != edgegroupfront.DurableActivationMatched {
		return nil
	}
	var current participation.RecoveryWorkerAuthority
	switch {
	case recovery.GroupHead != nil && recovery.NodeHistory == nil:
		if reference == nil || !reference.WorkerCommitted || reference.FrontSelection != frontMatchesCommitted {
			return nil
		}
		current = recovery.GroupHead.Current
	case recovery.NodeHistory != nil && recovery.GroupHead == nil:
		history := recovery.NodeHistory
		if recovery.Status != "node_local_live_activation_matches" || history.Service != *service || len(target.Endpoints) == 0 ||
			target.DurableActivation.Digest != history.ActivationDigest || !target.DurableActivation.UpdatedAt.Equal(history.ActivatedAt) {
			return nil
		}
		current = history.Worker
	default:
		return nil
	}

	result := &participation.RecoveryRouteObservations{Status: "public_route_proof_unavailable", Address: service.Address}
	if len(member.Probes) < 2 || len(member.Probes) > 8 {
		return result
	}
	proofs := make([]participation.RecoveryRouteObservation, len(member.Probes))
	var checks sync.WaitGroup
	for i, route := range member.Probes {
		checks.Go(func() {
			proof, err := probe(ctx, route.Host, route.Path, service.Address, "", 5*time.Second)
			if err == nil {
				proofs[i] = participation.RecoveryRouteObservation{Host: route.Host, Path: route.Path, Proof: proof}
			}
		})
	}
	checks.Wait()

	validThrough := time.Now().Add(participation.RecoveryRouteMinValidity)
	for _, sample := range proofs {
		proof := sample.Proof
		if proof.EdgeID != member.Node || proof.GroupID != member.Group || proof.Version != current.BundleGeneration ||
			proof.State != "" || proof.TrafficRelease == nil || !proof.BundleValidUntil.IsZero() ||
			!reflect.DeepEqual(proof.TrafficRelease, proofs[0].Proof.TrafficRelease) ||
			proof.CheckedAt.Before(target.DurableActivation.UpdatedAt) || !proof.ValidUntil.After(validThrough) {
			return result
		}
	}
	result.Status, result.Probes = "public_routes_match_committed_bundle", proofs
	return result
}
