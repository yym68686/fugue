package api

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformcontrol"
	"fugue/internal/platformproducer"
	"fugue/internal/platformproducer/offlinerecovery"
	"fugue/internal/platformproducer/offlinerecovery/edgecode"
	"fugue/internal/store"
)

func (s *Server) persistPassiveRecovery(ctx context.Context, nodes map[string]model.EdgeNode, fronts []passiveFrontRead) error {
	holds, err := s.signedRecoveryHolds(ctx)
	if err != nil {
		return err
	}
	var firstErr error
	for _, hold := range holds {
		if hold.Recovery == nil || hold.Recovery.PassiveSince.IsZero() {
			continue
		}
		node, found := nodes[hold.EdgeID]
		if !found || node.Draining || node.EdgeGroupID != hold.EdgeGroupID || node.PublicIPv4 != hold.PublicIPv4 {
			continue
		}
		for _, front := range fronts {
			if front.node != node.ID || front.status != "ready" || front.identity == nil || front.stats == nil {
				continue
			}
			client, err := s.edgeEnrollmentClusterClient()
			if err != nil {
				return codeObservationError("code_observation_unavailable", "cluster_client")
			}
			code, success, err := capacityCodeReader(client, s.controlPlaneNamespace).ObserveBusiness(ctx, node, hold.Recovery.WorkerTarget != nil)
			client.closeIdleConnections()
			if err == nil {
				code, err = edgecode.BindRecovery(hold, code)
			}
			if err != nil {
				if firstErr == nil {
					firstErr = err
				}
				continue
			}
			if code.FrontPodUID != front.identity.Backend.PodUID || !code.Valid() {
				continue
			}
			at := time.Now().UTC()
			_, err = s.store.UpdateObservationCheckpoint(ctx, platformproducer.OfflineRecoveryKey(hold), func(raw []byte) ([]byte, error) {
				var old platformproducer.OfflineRecoveryObservation
				if len(raw) > 4096 || len(raw) != 0 && json.Unmarshal(raw, &old) != nil {
					return nil, fmt.Errorf("invalid passive recovery checkpoint")
				}
				next := old.RecordPassive(hold, code, front.stats.LastForwardFailure, success, at)
				if reflect.DeepEqual(old, next) {
					return nil, nil
				}
				return json.Marshal(next)
			})
			if err != nil && firstErr == nil {
				firstErr = err
			}
			break
		}
	}
	return firstErr
}

func (s *Server) readOfflineRecovery(ctx context.Context, hold platformproducer.OfflineEdge) (platformproducer.OfflineRecoveryObservation, error) {
	return offlinerecovery.ReadObservation(ctx, s.store.ReadObservationCheckpoint, hold)
}

func (s *Server) readOfflineCode(ctx context.Context, hold platformproducer.OfflineEdge, node model.EdgeNode) (platformproducer.CapacityCodeIdentity, error) {
	target := hold.Recovery.WorkerTarget
	read := s.offlineCapacityCode
	if read == nil {
		read = s.readCapacityCode
		if target != nil {
			read = func(ctx context.Context, node model.EdgeNode) (platformproducer.CapacityCodeIdentity, error) {
				return s.readCapacityCodeIdentity(ctx, node, true)
			}
		}
	}
	code, err := read(ctx, node)
	if err != nil {
		return code, err
	}
	return edgecode.BindRecovery(hold, code)
}

func (s *Server) offlineRecoveryReady(ctx context.Context, hold platformproducer.OfflineEdge, o platformproducer.OfflineRecoveryObservation, node model.EdgeNode, at time.Time) bool {
	if !o.Ready(hold, at) {
		return false
	}
	if hold.Recovery.PassiveSince.IsZero() && !offlinerecovery.RequiresRouteCode(hold) && hold.Recovery.WorkerTarget == nil {
		return true
	}
	expected := o.RouteCode
	if hold.Recovery.Capacity != nil && o.Capacity != nil {
		expected = &o.Capacity.Code
	}
	if expected == nil || !expected.Valid() || hold.Recovery.PassiveSince.IsZero() && hold.Recovery.Capacity == nil && o.LastResult != "route_code_verified" || node.ID != hold.EdgeID ||
		node.EdgeGroupID != hold.EdgeGroupID || node.PublicIPv4 != hold.PublicIPv4 || node.Draining ||
		!edgeNodeRouteServingCapable(node, time.Now().UTC()) {
		return false
	}
	code, err := s.readOfflineCode(ctx, hold, node)
	return err == nil && code == *expected
}

func (s *Server) projectDNSReadinessWithRecovery(ctx context.Context, result *platformIntentProjectionResponse, nodes []model.EdgeNode, at time.Time, input *platformproducer.ProjectionPolicyInput) error {
	return s.projectDNSReadinessWithRecoveryChecked(ctx, result, nodes, at, input, s.store.RetiredPlatformConsumerTargets)
}

func offlineEdgeRouteEnrollments(hold platformproducer.OfflineEdge) ([2]store.PlatformConsumerRetirementTarget, error) {
	enrollment := ""
	if hold.WorkerEnrollment != nil {
		enrollment = hold.WorkerEnrollment.ID
	}
	id, err := platformcontrol.EnrolledPlatformConsumerID(model.PlatformConsumerComponentEdgeWorker, hold.EdgeID, platformcontrol.ConsumerAuthorityID(hold.EdgeGroupID), "global", enrollment)
	if err != nil {
		return [2]store.PlatformConsumerRetirementTarget{}, err
	}
	// Global offline intent is shared by the DNS candidate and both
	// worker-owned route artifacts in its ReleaseSet.
	return [2]store.PlatformConsumerRetirementTarget{
		{ConsumerID: id, ArtifactKind: model.PlatformArtifactKindEdgeRouteBundle, ScopeKey: "global"},
		{ConsumerID: id, ArtifactKind: model.PlatformArtifactKindCaddyRouteConfig, ScopeKey: "global"},
	}, nil
}

func (s *Server) projectDNSReadinessWithRecoveryChecked(ctx context.Context, result *platformIntentProjectionResponse, nodes []model.EdgeNode, at time.Time, input *platformproducer.ProjectionPolicyInput, lookup func(context.Context, []store.PlatformConsumerRetirementTarget) (map[store.PlatformConsumerRetirementTarget]bool, error)) error {
	if input == nil || len(input.OfflineEdges) == 0 {
		return projectDNSReadinessWithPolicy(result, nodes, at, input)
	}
	effective, observations, err := s.effectiveOfflineEdgeHolds(ctx, nodes, at, input.OfflineEdges, lookup)
	if err != nil {
		return err
	}
	copy := *input
	copy.OfflineEdges = effective
	if err := projectDNSReadinessWithPolicy(result, nodes, at, &copy); err != nil {
		return err
	}
	result.hostedAddressHolds = offlineHostedAddressHolds(effective)
	return setOfflineRecoveryFact(&result.RuntimeSnapshot, observations, at)
}

func (s *Server) effectiveOfflineEdgeHolds(ctx context.Context, nodes []model.EdgeNode, at time.Time, holds []platformproducer.OfflineEdge, lookup func(context.Context, []store.PlatformConsumerRetirementTarget) (map[store.PlatformConsumerRetirementTarget]bool, error)) ([]platformproducer.OfflineEdge, []platformproducer.OfflineRecoveryObservation, error) {
	if err := platformproducer.ValidateOfflineEdges(holds); err != nil {
		return nil, nil, err
	}
	observations := []platformproducer.OfflineRecoveryObservation{}
	var targets []store.PlatformConsumerRetirementTarget
	var inventory map[string]model.EdgeNode
	for _, hold := range holds {
		if hold.Recovery != nil {
			o, err := s.readOfflineRecovery(ctx, hold)
			if err != nil {
				// Missing/corrupt recovery facts cannot release a hold. They
				// also cannot stop publication to the remaining valid members.
				if s.log != nil {
					s.log.Printf("offline recovery observation unavailable edge_id=%s; retaining hold: %v", hold.EdgeID, err)
				}
				continue
			}
			if (!hold.Recovery.PassiveSince.IsZero() || offlinerecovery.RequiresRouteCode(hold) || hold.Recovery.WorkerTarget != nil) && inventory == nil {
				inventory = make(map[string]model.EdgeNode, len(nodes))
				for _, node := range nodes {
					inventory[node.ID] = node
				}
			}
			if s.offlineRecoveryReady(ctx, hold, o, inventory[hold.EdgeID], at) {
				enrollments, err := offlineEdgeRouteEnrollments(hold)
				if err != nil {
					return nil, nil, err
				}
				targets = append(targets, enrollments[:]...)
				observations = append(observations, o)
			}
		}
	}
	if len(targets) > 0 {
		retired, err := lookup(ctx, targets)
		if err != nil {
			return nil, nil, fmt.Errorf("check permanent consumer retirement before offline recovery: %w", err)
		}
		// A fresh probe establishes readiness, not enrollment authority.
		// Omit ineligible evidence before signing so replay retains the
		// original offline hold, rather than editing a prepared topology.
		eligible := observations[:0]
		for i, o := range observations {
			blocked := false
			for _, target := range targets[2*i : 2*i+2] {
				if retired[target] {
					blocked = true
					if s.log != nil {
						s.log.Printf("offline hold retained: permanently retired consumer edge_id=%s consumer_id=%s artifact_kind=%s scope=%s", o.EdgeID, target.ConsumerID, target.ArtifactKind, target.ScopeKey)
					}
				}
			}
			if blocked {
				continue
			}
			eligible = append(eligible, o)
		}
		observations = eligible
	}
	effective, err := platformproducer.EffectiveOfflineHolds(nodes, holds, observations, at)
	return effective, observations, err
}

func offlineHostedAddressHolds(holds []platformproducer.OfflineEdge) []platformconfig.HostedAddressHold {
	var out []platformconfig.HostedAddressHold
	for _, h := range holds {
		out = append(out, platformconfig.HostedAddressHold{EdgeID: h.EdgeID, EdgeGroupID: h.EdgeGroupID, Address: h.PublicIPv4})
	}
	return out
}

func setOfflineRecoveryFact(snapshot *platformconfig.RuntimeSnapshot, observations []platformproducer.OfflineRecoveryObservation, at time.Time) error {
	if len(observations) > 0 {
		if snapshot.Facts == nil {
			snapshot.Facts = map[string]any{}
		}
		// JSON storage form is also the compiler form; this prevents replay drift.
		raw, _ := json.Marshal(map[string]any{"captured_at": at, "observations": observations})
		var fact map[string]any
		if err := json.Unmarshal(raw, &fact); err != nil {
			return err
		}
		snapshot.Facts[platformproducer.OfflineRecoveryFact] = fact
	}
	return nil
}
