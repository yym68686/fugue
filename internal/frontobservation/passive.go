package frontobservation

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

// ReadProxy reads a bounded response from a selected Kubernetes Pod proxy.
type ReadProxy func(context.Context, string, any, int64) error

func CollectPassive(ctx context.Context, read ReadJSON, proxy ReadProxy, namespace string, nodes []model.EdgeNode) []observation.FrontRead {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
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
				out[i] = ReadPassive(ctx, read, proxy, namespace, node)
			case <-ctx.Done():
				out[i] = observation.FrontRead{Node: node.ID, Status: "observation_budget"}
			}
		}()
	}
	wg.Wait()
	return out
}

func ReadPassive(ctx context.Context, read ReadJSON, proxy ReadProxy, namespace string, node model.EdgeNode) observation.FrontRead {
	ctx = kubeauth.WithObservationSite(ctx, kubeauth.ObservePublicFront)
	result := observation.FrontRead{Node: node.ID, Status: "binding_unavailable"}
	b, err := Resolve(ctx, read, namespace, node)
	if err != nil {
		return result
	}
	var batch frontnetwork.PassiveBatch
	path := b.ProxyPath + frontnetwork.PassivePath
	batchErr := proxy(ctx, path+"?"+frontnetwork.PassiveStatsQuery, &batch, frontnetwork.PassiveResponseLimit)
	if batchErr != nil {
		// Old and new API/Front replicas coexist during a rolling release.
		batch = frontnetwork.PassiveBatch{}
		batchErr = proxy(ctx, path, &batch, frontnetwork.PassiveResponseLimit)
	}
	backend, err := b.VerifiedBackend(ctx, read, node)
	if err != nil {
		return result
	}
	identity := &edgequality.PassiveFrontIdentity{Backend: *backend}
	for _, c := range b.Pod.Status.ContainerStatuses {
		if c.Name == "edge-front" && c.State.Running != nil {
			identity.ProcessStartedAt = c.State.Running.StartedAt.Time
		}
	}
	if identity.ProcessStartedAt.IsZero() {
		return result
	}
	if slices.Contains(b.Service.Spec.ExternalIPs, node.PublicIPv4) {
		identity.IPv4 = node.PublicIPv4
	}
	if slices.Contains(b.Service.Spec.ExternalIPs, node.PublicIPv6) {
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
