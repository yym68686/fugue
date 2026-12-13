package controller

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"fugue/internal/runtime"
)

const (
	managedAppAuditPageSize = 64
	managedAppAuditSpacing  = time.Second
	managedAppTaskTimeout   = time.Minute
	managedAppEventBurst    = 8
	managedAppQueueLimit    = 1024
)

type managedAppKey struct{ namespace, name string }

// Operation notifications are hints, not the source of desired state. Coalesce
// by object identity and keep memory bounded even while the API is unavailable.
// A hint arriving while that key is running remains queued for another pass.
type managedAppQueue struct {
	mu      sync.Mutex
	pending map[managedAppKey]struct{}
	keys    []managedAppKey
	wake    chan struct{}
}

func newManagedAppQueue() *managedAppQueue {
	return &managedAppQueue{pending: make(map[managedAppKey]struct{}), wake: make(chan struct{}, 1)}
}

func (q *managedAppQueue) add(key managedAppKey) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, exists := q.pending[key]; exists || len(q.keys) >= managedAppQueueLimit {
		return
	}
	q.pending[key] = struct{}{}
	q.keys = append(q.keys, key)
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

func (q *managedAppQueue) pop() (managedAppKey, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.keys) == 0 {
		return managedAppKey{}, false
	}
	key := q.keys[0]
	q.keys[0] = managedAppKey{}
	q.keys = q.keys[1:]
	delete(q.pending, key)
	return key, true
}

var errManagedAppAuditExpired = errors.New("managed app audit cursor expired")

func (c *kubeClient) listManagedAppAuditKeys(ctx context.Context, cursor string) ([]managedAppKey, string, error) {
	query := url.Values{"limit": {strconv.Itoa(managedAppAuditPageSize)}}
	if cursor != "" {
		query.Set("continue", cursor)
	}
	var page struct {
		Items    []struct{ Metadata runtime.ManagedAppMeta }
		Metadata struct{ Continue string }
	}
	path := "/apis/" + runtime.ManagedAppAPIVersion + "/" + runtime.ManagedAppPlural + "?" + query.Encode()
	status, err := c.doMetadataList(ctx, path, &page)
	if status == http.StatusGone && cursor != "" {
		return nil, "", errManagedAppAuditExpired
	}
	if err != nil {
		return nil, "", err
	}
	keys := make([]managedAppKey, 0, len(page.Items))
	for _, item := range page.Items {
		if item.Metadata.Namespace != "" && item.Metadata.Name != "" {
			keys = append(keys, managedAppKey{item.Metadata.Namespace, item.Metadata.Name})
		}
	}
	return keys, page.Metadata.Continue, nil
}

type managedAppAudit struct {
	handoffTick <-chan time.Time
	handoffs    managedAppAuditTask
	list        func(context.Context, string) ([]managedAppKey, string, error)
	reconcile   func(context.Context, managedAppKey, bool) error
	maintenance []func(context.Context) ([]managedAppAuditTask, error)
	log         func(string, ...any)
	spacing     time.Duration
	interval    time.Duration
}

type managedAppAuditStatsKey struct{}
type managedAppAuditTask func(context.Context) error

func runManagedAppAuditWork(ctx context.Context, work []managedAppAuditTask) error {
	var failures []error
	for _, run := range work {
		if err := ctx.Err(); err != nil {
			return errors.Join(append(failures, err)...)
		}
		if err := run(ctx); err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}

// run has only one in-flight application/task. Operation dispatch and hint
// resolution are independent of this worker. Foreground hints jump ahead of
// the next audit item, with a small fairness budget so drift still gets checked
// during sustained events. Timers start at completion: late work cannot accrue
// a backlog of ticks or cause catch-up bursts.
func (a managedAppAudit) run(ctx context.Context, queue *managedAppQueue) {
	timer := time.NewTimer(a.spacing)
	defer timer.Stop()
	var (
		keys                      []managedAppKey
		work                      []managedAppAuditTask
		cursor                    string
		listed, due               bool
		maintenance, urgent, seen int
		failures                  int
		failedPages               int
		started                   = time.Now()
		stats                     = &kubeWriteStats{}
	)
	// A full pass plus its configured pause can exceed the approval lifetime.
	// Consume handoffs on this same serial worker, even during the pause.
	handoffDue := false
	for ctx.Err() == nil {
		if handoffDue {
			task, cancel := context.WithTimeout(ctx, managedAppTaskTimeout)
			err := a.handoffs(task)
			cancel()
			if err != nil && ctx.Err() == nil {
				a.log("postgres handoff: %v", err)
			}
			handoffDue = false
		}
		select {
		case <-a.handoffTick:
			handoffDue = true
		case <-timer.C:
			due = true
		default:
		}
		if !due || urgent < managedAppEventBurst {
			if key, ok := queue.pop(); ok {
				urgent = min(urgent+1, managedAppEventBurst)
				task, cancel := context.WithTimeout(ctx, managedAppTaskTimeout)
				err := a.reconcile(task, key, false)
				cancel()
				if err != nil && ctx.Err() == nil {
					a.log("managed app event reconcile %s/%s: %v", key.namespace, key.name, err)
				}
				continue
			}
		}
		if !due {
			if handoffDue {
				continue
			}
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
				due = true
			case <-a.handoffTick:
				handoffDue = true
			case <-queue.wake:
			}
			continue
		}

		task, cancel := context.WithTimeout(ctx, managedAppTaskTimeout)
		delay := a.spacing
		switch {
		case !listed || cursor != "":
			page, next, err := a.list(task, cursor)
			if err != nil && ctx.Err() == nil {
				a.log("managed app audit list cursor expired=%v: %v", errors.Is(err, errManagedAppAuditExpired), err)
				failedPages = min(failedPages+1, 5)
				delay = minDuration(a.interval, time.Second<<failedPages)
				if errors.Is(err, errManagedAppAuditExpired) {
					keys, cursor, listed = nil, "", false
				}
			} else if err == nil {
				// Drain LIST pages before reconciling individual objects so a
				// slow application cannot exhaust the API's continuation TTL.
				keys, cursor, listed = append(keys, page...), next, true
				failedPages = 0
			}
		case len(work) > 0:
			run := work[0]
			work[0], work = nil, work[1:]
			if err := run(withManagedAppWriteObservation(task, stats)); err != nil && ctx.Err() == nil {
				failures++
				a.log("managed app audit maintenance: %v", err)
			}
		case maintenance < len(a.maintenance) && (maintenance == 0 || len(keys) == 0):
			var err error
			work, err = a.maintenance[maintenance](task)
			if err != nil && ctx.Err() == nil {
				failures++
				a.log("managed app audit maintenance: %v", err)
			}
			maintenance++
		case len(keys) > 0:
			key := keys[0]
			keys[0] = managedAppKey{}
			keys = keys[1:]
			seen++
			if err := a.reconcile(context.WithValue(task, managedAppAuditStatsKey{}, stats), key, true); err != nil && ctx.Err() == nil {
				failures++
				a.log("managed app audit %s/%s: %v", key.namespace, key.name, err)
				if errors.Is(err, context.DeadlineExceeded) || shouldRetryKubernetesApplyError(err) {
					delay = 2 * time.Second
				}
			}
		default:
			a.log("managed app audit pass completed managed_apps=%d failures=%d duration_ms=%d %s", seen, failures, time.Since(started).Milliseconds(), stats.summary())
			stats.reset()
			keys, cursor, listed, seen, failures, maintenance = nil, "", false, 0, 0, 0
			// Avoid synchronizing normal audit starts with other periodic
			// platform work. The configured pause is always the minimum.
			delay = a.interval + rand.N(a.interval/20+1)
			started = time.Now().Add(delay)
		}
		cancel()
		due, urgent = false, 0
		timer.Reset(delay)
	}
}

func (s *Service) startManagedAppReconcile(ctx context.Context, interval time.Duration) (chan<- string, func()) {
	if !s.Config.KubectlApply {
		return nil, func() {}
	}
	if interval < managedAppAuditSpacing {
		interval = managedAppAuditSpacing
	}
	ctx, cancel := context.WithCancel(ctx)
	log := func(string, ...any) {}
	if s.Logger != nil {
		log = s.Logger.Printf
	}
	queue := newManagedAppQueue()
	hints := make(chan string, 64)
	resolved, audited := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(resolved)
		for ctx.Err() == nil {
			select {
			case <-ctx.Done():
				return
			case operationID := <-hints:
				key, found, err := s.managedAppEventKey(ctx, operationID)
				if err != nil && ctx.Err() == nil {
					log("resolve managed app notification: %v", err)
				} else if found {
					queue.add(key)
				}
			}
		}
	}()
	go func() {
		defer close(audited)
		maintenance := func(name string, f func(context.Context, *kubeClient) ([]managedAppAuditTask, error)) func(context.Context) ([]managedAppAuditTask, error) {
			return func(ctx context.Context) ([]managedAppAuditTask, error) {
				client, err := s.kubeClient()
				if err != nil {
					return nil, err
				}
				work, err := f(ctx, client)
				if err != nil {
					return nil, fmt.Errorf("load %s: %w", name, err)
				}
				return work, nil
			}
		}
		handoffs := time.NewTicker(30 * time.Second)
		defer handoffs.Stop()
		managedAppAudit{
			handoffTick: handoffs.C, handoffs: s.reconcilePostgresHandoffs,
			list: func(ctx context.Context, cursor string) ([]managedAppKey, string, error) {
				client, err := s.kubeClient()
				if err != nil {
					return nil, "", err
				}
				return client.listManagedAppAuditKeys(ctx, cursor)
			},
			reconcile: s.reconcileManagedAppKey,
			maintenance: []func(context.Context) ([]managedAppAuditTask, error){
				maintenance("live postgres audit", s.loadLivePostgresAudit),
				maintenance("postgres credential cleanup audit", func(ctx context.Context, c *kubeClient) ([]managedAppAuditTask, error) {
					return c.loadTerminatingPostgresCredentialAudit(ctx)
				}),
			},
			log: log, spacing: managedAppAuditSpacing,
			interval: interval,
		}.run(ctx, queue)
	}()
	return hints, func() {
		cancel()
		<-resolved
		<-audited
	}
}

func minDuration(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}
