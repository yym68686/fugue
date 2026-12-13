package edgecontrol

import (
	"context"
	"errors"
	"sync"
	"time"
)

const authorityRuntimeRefreshInterval = 5 * time.Minute

type AuthorityRuntime struct {
	RouteIntents RouteIntentSource
	Compiler     GroupShadowCompiler
	Publisher    GroupAuthorityPublisher
	GroupIDs     []string
	Status       *AuthorityRuntimeState
	observations authorityReconcileObservations

	mu                  sync.Mutex
	lastRouteIntentGen  string
	lastInventoryDigest string
	lastInventoryKnown  bool
	lastReconcileAt     time.Time
	lastBatch           AuthorityRuntimeBatch
	hasBatch            bool
}

type AuthorityRuntimeBatch struct {
	Compiled  GroupShadowBatch    `json:"compiled"`
	Published GroupAuthorityBatch `json:"published"`
	Candidate GroupCandidateBatch `json:"candidate,omitempty"`
}

func (runtime *AuthorityRuntime) cachedBatchValid(routeIntentGeneration, inventoryDigest string, inventoryKnown bool, now time.Time) bool {
	if runtime == nil {
		return false
	}
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	return runtime.hasBatch && inventoryKnown && runtime.lastInventoryKnown && routeIntentGeneration == runtime.lastRouteIntentGen && inventoryDigest == runtime.lastInventoryDigest && now.Sub(runtime.lastReconcileAt) < authorityRuntimeRefreshInterval
}

func (runtime *AuthorityRuntime) RunOnce(ctx context.Context) (result AuthorityRuntimeBatch, skipped bool, resultErr error) {
	trace := runtime.observations.begin()
	defer func() { trace.finish(result, skipped, resultErr) }()
	if runtime.RouteIntents == nil {
		return AuthorityRuntimeBatch{}, false, errors.New("edge-control authority RouteIntent source is nil")
	}
	trace.phase("route_fetch")
	snapshot, err := runtime.RouteIntents.FetchRouteIntents(ctx)
	if err != nil {
		return AuthorityRuntimeBatch{}, false, err
	}
	trace.source(snapshot, false)
	trace.phase("inventory_read")
	inventoryDigest := ""
	inventoryKnown := false
	if runtime.Compiler.Inventory != nil && len(runtime.GroupIDs) == 1 {
		inventory, readErr := runtime.Compiler.Inventory.ReadGroupInventory(ctx, runtime.GroupIDs[0])
		trace.phaseError(readErr)
		if readErr == nil {
			inventoryDigest = groupInventorySemanticDigest(inventory)
			inventoryKnown = true
		}
	}
	now := time.Now().UTC()
	trace.phase("cache_check")
	if runtime.cachedBatchValid(routeIntentSemanticDigest(snapshot), inventoryDigest, inventoryKnown, now) {
		runtime.mu.Lock()
		batch := runtime.lastBatch
		runtime.mu.Unlock()
		return batch, true, nil
	}
	trace.phase("compile")
	compiled, err := runtime.Compiler.Reconcile(ctx, snapshot, runtime.GroupIDs)
	if err != nil {
		return AuthorityRuntimeBatch{}, false, err
	}
	if snapshot.TrafficRelease != nil {
		trace.phase("route_recheck")
		current, err := runtime.RouteIntents.FetchRouteIntents(ctx)
		trace.phaseError(err)
		if err == nil {
			trace.source(current, true)
		}
		if err != nil || routeIntentSemanticDigest(current) != routeIntentSemanticDigest(snapshot) {
			if err == nil {
				trace.inputChanged()
			}
			return AuthorityRuntimeBatch{}, false, errors.New("traffic release changed before group publication; retain serving artifact")
		}
	}
	trace.phase("publish")
	published, err := runtime.Publisher.Publish(ctx, compiled)
	if err != nil {
		return AuthorityRuntimeBatch{}, false, err
	}
	trace.phase("cache_store")
	batch := AuthorityRuntimeBatch{Compiled: compiled, Published: published}
	runtime.mu.Lock()
	runtime.lastRouteIntentGen = routeIntentSemanticDigest(snapshot)
	runtime.lastInventoryDigest = inventoryDigest
	runtime.lastInventoryKnown = inventoryKnown
	runtime.lastReconcileAt = now
	runtime.lastBatch = batch
	runtime.hasBatch = true
	runtime.mu.Unlock()
	return batch, false, nil
}

type AuthorityRuntimeObservation struct {
	RouteIntentGeneration string `json:"route_intent_generation,omitempty"`
	Published             int    `json:"published"`
	Failed                int    `json:"failed"`
	CandidatePublished    int    `json:"candidate_published,omitempty"`
	FailureCode           string `json:"failure_code,omitempty"`
	SkippedUnchanged      bool   `json:"skipped_unchanged,omitempty"`
}

// Slow only repeated source outages. An observed change, an authorization
// decision or a valid fetch restores the ordinary reconciliation cadence.
func routeFetchDelay(interval, previous time.Duration, err error) time.Duration {
	if !errors.Is(err, ErrRouteIntentFetch) || previous == 0 || interval >= 2*time.Minute {
		return interval
	}
	return min(2*time.Minute, 2*previous)
}

func (runtime *AuthorityRuntime) Run(ctx context.Context, interval time.Duration, observe func(AuthorityRuntimeObservation)) error {
	if ctx == nil {
		return errors.New("edge-control authority runtime context is nil")
	}
	if interval <= 0 {
		return errors.New("edge-control authority runtime interval must be positive")
	}
	if observe == nil {
		observe = func(AuthorityRuntimeObservation) {}
	}
	if err := ctx.Err(); err != nil {
		return nil
	}
	var retry time.Duration
	timer := time.NewTimer(interval)
	defer timer.Stop()
	for {
		started := time.Now()
		batch, skipped, err := runtime.RunOnce(ctx)
		observation := AuthorityRuntimeObservation{}
		if err != nil {
			observation.FailureCode = RouteIntentFailureCode(err)
		} else {
			observation.SkippedUnchanged = skipped
			observation.RouteIntentGeneration = batch.Published.RouteIntentGeneration
			observation.Published = batch.Published.Published
			observation.Failed = batch.Published.Failed
			for _, result := range batch.Published.Results {
				if result.Status == GroupAuthorityStatusFailed && result.FailureCode != "" {
					observation.FailureCode = result.FailureCode
					break
				}
			}
		}
		if runtime.Status != nil {
			runtime.Status.Observe(observation)
		}
		observe(observation)
		delay := routeFetchDelay(interval, retry, err)
		retry = 0
		if errors.Is(err, ErrRouteIntentFetch) {
			retry = delay
		} else {
			delay = max(0, interval-time.Since(started))
		}
		timer.Reset(delay)
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
		}
	}
}
