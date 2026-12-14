package planning

import (
	"context"
	"sync"
	"time"

	"fugue/internal/model"
	"fugue/internal/routeprobe"
)

// Budget owns the local per-observer cooldown and finite identity cache.
// The zero value is ready to use.
type Budget struct {
	mu   sync.Mutex
	last map[string]time.Time
}

// ReadyCandidates checks independent physical listeners concurrently, keeping
// the original node order and the corresponding proof at the same index.
// Both the measurement planner and DNS observer admit at most eight nodes.
func ReadyCandidates(ctx context.Context, nodes []model.EdgeNode, probe func(context.Context, model.EdgeNode) (routeprobe.Proof, error)) ([]model.EdgeNode, []routeprobe.Proof) {
	if len(nodes) > 8 || ctx.Err() != nil {
		return nil, nil
	}
	results := make([]*routeprobe.Proof, len(nodes))
	var workers sync.WaitGroup
	limit := make(chan struct{}, 4)
	for i, node := range nodes {
		workers.Go(func() {
			select {
			case limit <- struct{}{}:
				defer func() { <-limit }()
			case <-ctx.Done():
				return
			}
			if ctx.Err() != nil {
				return
			}
			proof, err := probe(ctx, node)
			if err == nil && proof.EdgeID == node.ID && proof.GroupID == node.EdgeGroupID && proof.State == "" {
				results[i] = &proof
			}
		})
	}
	workers.Wait()
	if ctx.Err() != nil {
		return nil, nil
	}
	ready, proofs := []model.EdgeNode{}, []routeprobe.Proof{}
	for i, proof := range results {
		if proof != nil {
			ready = append(ready, nodes[i])
			proofs = append(proofs, *proof)
		}
	}
	return ready, proofs
}

func (b *Budget) Reserve(observer string, now time.Time) bool {
	if !b.mu.TryLock() {
		return false
	}
	defer b.mu.Unlock()
	if b.last == nil {
		b.last = map[string]time.Time{}
	}
	for identity, at := range b.last {
		if now.Sub(at) >= 5*time.Minute {
			delete(b.last, identity)
		}
	}
	if len(b.last) >= 128 || now.Sub(b.last[observer]) < 30*time.Second {
		return false
	}
	b.last[observer] = now
	return true
}
