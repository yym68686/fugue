package api

import (
	"context"
	"slices"
	"sync"
	"time"

	"fugue/internal/edgequality"
	"fugue/internal/frontnetwork"
	"fugue/internal/kubeauth"
	"fugue/internal/model"
	"fugue/internal/passiveasn/evidence"
	"fugue/internal/passiveasn/observation"
)

func (s *Server) collectPassiveFronts(ctx context.Context, nodes []model.EdgeNode) []observation.FrontRead {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	client, err := s.newClusterNodeClient()
	if err != nil {
		return nil
	}
	defer client.closeIdleConnections()
	out := make([]observation.FrontRead, len(nodes))
	var wg sync.WaitGroup
	budget := make(chan struct{}, 4)
	for i, node := range nodes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case budget <- struct{}{}:
				defer func() { <-budget }()
				out[i] = s.readPassiveFront(ctx, client, node)
			case <-ctx.Done():
				out[i] = observation.FrontRead{Node: node.ID, Status: "observation_budget"}
			}
		}()
	}
	wg.Wait()
	return out
}

func (s *Server) readPassiveFront(ctx context.Context, client *clusterNodeClient, node model.EdgeNode) observation.FrontRead {
	ctx = kubeauth.WithObservationSite(ctx, kubeauth.ObservePublicFront)
	result := observation.FrontRead{Node: node.ID, Status: "binding_unavailable"}
	b, err := s.resolvePublicFrontBinding(ctx, client, node)
	if err != nil {
		return result
	}
	var batch frontnetwork.PassiveBatch
	path := b.proxyPath + frontnetwork.PassivePath
	batchErr := readDNSPodObservation(ctx, client, path+"?"+frontnetwork.PassiveStatsQuery, &batch, frontnetwork.PassiveResponseLimit)
	if batchErr != nil {
		// Old and new API/Front replicas coexist during a rolling release.
		batch = frontnetwork.PassiveBatch{}
		batchErr = readDNSPodObservation(ctx, client, path, &batch, frontnetwork.PassiveResponseLimit)
	}
	backend, err := b.verifiedBackend(ctx, client, node)
	if err != nil {
		return result
	}
	identity := &edgequality.PassiveFrontIdentity{Backend: *backend}
	for _, c := range b.pod.Status.ContainerStatuses {
		if c.Name == "edge-front" && c.State.Running != nil {
			identity.ProcessStartedAt = c.State.Running.StartedAt.Time
		}
	}
	if identity.ProcessStartedAt.IsZero() {
		return result
	}
	if slices.Contains(b.service.Spec.ExternalIPs, node.PublicIPv4) {
		identity.IPv4 = node.PublicIPv4
	}
	if slices.Contains(b.service.Spec.ExternalIPs, node.PublicIPv6) {
		identity.IPv6 = node.PublicIPv6
	}
	result.Identity = identity
	result.Status = "batch_unavailable"
	// An old Front can still prove its selected runtime identity. Its
	// absence of the new batch API must not erase verified legacy evidence.
	if batchErr != nil {
		return result
	}
	result.Samples, result.Status = evidence.BindFrontBatch(batch, node, *identity, time.Now().UTC())
	if result.Status == "ready" {
		result.Stats = batch.Stats
	}
	return result
}
