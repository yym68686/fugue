package rolloutcapacity

import (
	"context"
	"sort"
	"strings"
	"sync"
	"time"

	"fugue/internal/runtime"
)

// Slots serialize local preflight and rollout admission for equivalent
// scheduling constraints. Kubernetes capacity accounting remains authoritative.
type Slots struct {
	domains sync.Map
}

type slot struct {
	busy   chan struct{}
	mu     sync.Mutex
	holder string
}

func (s *Slots) Acquire(ctx context.Context, scheduling runtime.SchedulingConstraints, operationID string, logf func(string, ...any)) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	value, _ := s.domains.LoadOrStore(domainKey(scheduling), &slot{busy: make(chan struct{}, 1)})
	lock := value.(*slot)
	select {
	case lock.busy <- struct{}{}:
	default:
		started := time.Now()
		lock.mu.Lock()
		holder := lock.holder
		lock.mu.Unlock()
		if logf != nil {
			logf("rollout capacity lock waiting operation=%s observed_holder=%s", operationID, holder)
		}
		select {
		case lock.busy <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if logf != nil {
			logf("rollout capacity lock acquired operation=%s wait_ms=%d", operationID, time.Since(started).Milliseconds())
		}
	}
	lock.mu.Lock()
	if err := ctx.Err(); err != nil {
		<-lock.busy
		lock.mu.Unlock()
		return nil, err
	}
	lock.holder = operationID
	lock.mu.Unlock()
	return sync.OnceFunc(func() {
		lock.mu.Lock()
		lock.holder = ""
		<-lock.busy
		lock.mu.Unlock()
	}), nil
}

func domainKey(scheduling runtime.SchedulingConstraints) string {
	parts := make([]string, 0, len(scheduling.NodeSelector)+len(scheduling.Tolerations))
	for key, value := range scheduling.NodeSelector {
		parts = append(parts, "selector:"+strings.TrimSpace(key)+"="+strings.TrimSpace(value))
	}
	for _, toleration := range scheduling.Tolerations {
		parts = append(parts, "toleration:"+strings.Join([]string{
			strings.TrimSpace(toleration.Key),
			strings.TrimSpace(toleration.Operator),
			strings.TrimSpace(toleration.Value),
			strings.TrimSpace(toleration.Effect),
		}, "="))
	}
	if len(parts) == 0 {
		return "cluster-default"
	}
	sort.Strings(parts)
	return strings.Join(parts, "\x00")
}
