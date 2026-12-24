package observability

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"fugue/internal/kubelease"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

const (
	kubernetesLogDedupWindow = 5 * time.Minute
	logCheckpointAPIBudget   = 3 * time.Second
	logLeaseHeartbeatTick    = 5 * time.Second
	logLeaseRenewAhead       = 30 * time.Second

	kubernetesLabelName               = "app.kubernetes.io/name"
	kubernetesLabelComponent          = "app.kubernetes.io/component"
	kubernetesLabelFugueAppID         = "fugue.pro/app-id"
	kubernetesLabelFugueOwnerAppID    = "fugue.pro/owner-app-id"
	kubernetesLabelFugueTenantID      = "fugue.pro/tenant-id"
	kubernetesLabelFugueProjectID     = "fugue.pro/project-id"
	kubernetesLabelFugueRuntimeID     = "fugue.io/runtime-id"
	kubernetesLabelBackingServiceType = "fugue.pro/backing-service-type"
	kubernetesLabelRolloutSubsystem   = "fugue.io/rollout-subsystem"
	kubernetesPublicDataPlane         = "public-data-plane"
)

type kubernetesLogCollector struct {
	pipeline       *Pipeline
	client         kubernetes.Interface
	nodeReader     *nodeLogReader
	podInventory   []*logPodInventory
	stopInventory  func()
	deduper        *logLineDeduper
	cursorsMu      sync.Mutex
	cursors        map[string]kubernetesLogCursor
	nodeRetries    map[string]kubernetesLogNodeRetry
	clock          func() time.Time
	targetOffset   int
	nextTargetKey  string
	cycleVisited   atomic.Int64
	cycleReads     atomic.Int64
	checkpoint     *logCheckpoint
	checkpointMu   sync.Mutex // serializes renewal, cursor CAS and journal ownership
	cancelLogCycle context.CancelFunc
	cancelLogWatch context.CancelFunc
	leaseSuspended bool
	deliveries     *logDeliveryTracker
	restored       map[string]logCheckpointPosition
	replayFloor    int64
	replayFilter   []byte
	cohortVersion  int
	cohorts        map[string]logCheckpointCohort
	cohortReceiver *logCheckpointCohort
	checkpointErr  error
}

type kubernetesLogTarget struct {
	pod       corev1.Pod
	container string
	previous  bool
}

type kubernetesLogIngestResult struct {
	ingested int
	scanned  int
}

// VerifyNodeLogRoot checks the mounted directory and kernel path confinement
// before the replacement can become ready. It does not open any tenant logs.
func VerifyNodeLogRoot(root, node string) error {
	reader, err := newNodeLogReader(root, node)
	if err != nil {
		return err
	}
	return reader.Close()
}

func (p *Pipeline) runKubernetesLogCollection() {
	defer p.wg.Done()
	collector, err := newKubernetesLogCollector(p)
	if err != nil {
		p.kubernetesLogErrors.Add(1)
		p.recordError(fmt.Errorf("initialize Kubernetes log collector: %w", err))
		return
	}
	if collector.nodeReader != nil {
		defer collector.nodeReader.Close()
	}
	collector.run()
}

func newKubernetesLogCollector(p *Pipeline) (*kubernetesLogCollector, error) {
	restConfig, err := rest.InClusterConfig()
	if err != nil {
		return nil, err
	}
	restConfig.UserAgent = "fugue-telemetry-agent"
	restConfig.QPS = float32(p.cfg.KubernetesLogQPS)
	restConfig.Burst = p.cfg.KubernetesLogBurst
	restConfig.Wrap(observeLogHTTPResponse)
	client, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		return nil, err
	}
	collector := newKubernetesLogCollectorWithClient(p, client)
	if p.cfg.LogCheckpointName != "" || p.cfg.LogCheckpointNamespace != "" {
		collector.checkpoint, err = newLogCheckpoint(client.CoordinationV1().Leases(p.cfg.LogCheckpointNamespace), p.cfg.LogCheckpointNamespace, p.cfg.LogCheckpointName)
		if err != nil {
			return nil, err
		}
		collector.checkpoint.directory = p.cfg.LogCheckpointDirectory
		collector.checkpoint.writeLease = p.cfg.LogCheckpointWriteMode == "lease"
		collector.checkpoint.preReadBudget = logLeaseHeartbeatTick + 2*logCheckpointAPIBudget
		collector.deliveries = &logDeliveryTracker{}
	} else if p.cfg.LogCheckpointDirectory != "" {
		return nil, errors.New("log checkpoint directory requires an ownership Lease")
	}
	if p.cfg.KubernetesLogNodeRoot != "" {
		collector.nodeReader, err = newNodeLogReader(p.cfg.KubernetesLogNodeRoot, p.cfg.KubernetesLogNodeName)
		if err != nil {
			return nil, fmt.Errorf("open node log root: %w", err)
		}
		if collector.checkpoint != nil && !p.cfg.KubernetesLogOtherNodesViaAPI {
			collector.checkpoint.requireReceiver = true
			if p.cfg.KubernetesLogSpoolWrite || p.cfg.KubernetesLogSpoolDrainOnly {
				collector.checkpoint.nodeName = p.cfg.KubernetesLogNodeName
				collector.checkpoint.namespaceScope = logReceiverScope(p.cfg.KubernetesLogNamespaces)
				collector.checkpoint.labelSelector = strings.TrimSpace(p.cfg.KubernetesLogLabelSelector)
				collector.checkpoint.nodes = client.CoreV1().Nodes()
			}
		}
	}
	return collector, nil
}

func newKubernetesLogCollectorWithClient(p *Pipeline, client kubernetes.Interface) *kubernetesLogCollector {
	maxEntries := p.cfg.KubernetesLogMaxLinesPerCycle * 2
	if maxEntries < 2048 {
		maxEntries = 2048
	}
	if maxEntries > 40000 {
		maxEntries = 40000
	}
	return &kubernetesLogCollector{
		pipeline: p,
		client:   client,
		deduper:  newLogLineDeduper(maxEntries),
	}
}

func (c *kubernetesLogCollector) run() {
	defer c.stopPodInventory()
	if c.checkpoint == nil {
		c.runCollectionLoop(func(ctx context.Context) { c.collectOnce(ctx) })
		return
	}
	renewCtx, stopRenewal := context.WithCancel(c.pipeline.ctx)
	renewerDone := make(chan struct{})
	go func() {
		defer close(renewerDone)
		tick := time.NewTicker(logLeaseHeartbeatTick)
		defer tick.Stop()
		for {
			select {
			case <-renewCtx.Done():
				return
			case <-tick.C:
				c.maintainLogLease(renewCtx)
			}
		}
	}()
	loaded, failed := false, false
	c.runCollectionLoop(func(ctx context.Context) {
		_, err := c.collectCheckpointedCycle(ctx, &loaded)
		if err != nil {
			if !failed {
				c.pipeline.kubernetesLogErrors.Add(1)
				c.pipeline.recordError(fmt.Errorf("Kubernetes log checkpoint: %w", err))
			}
		}
		failed = err != nil
	})
	stopRenewal()
	<-renewerDone
	if loaded {
		// Exporter cancellation can leave queued records; their receipts still
		// pin the replay frontier. Do not wait for or discard those payloads here.
		if err := c.saveCheckpoint(context.Background(), true); err != nil {
			c.pipeline.recordError(err)
		}
	}
}

func (c *kubernetesLogCollector) startPodInventory(cycle context.Context) {
	cfg := c.pipeline.cfg
	if c.podInventory != nil || c.nodeReader == nil || c.checkpoint == nil || !c.checkpoint.requireReceiver ||
		cfg.KubernetesLogOtherNodesViaAPI || cfg.KubernetesLogSpoolDrainOnly {
		return
	}
	// Only a verified receiver may discover Pod identities. The incumbent
	// still discovers synchronously because its API streams are named, not UID-bound.
	opts := c.logPodListOptions(cfg.KubernetesLogLabelSelector)
	// RoleBindings can scope Pod LIST/WATCH to an exact namespace, but a
	// node field selector does not scope an RBAC grant. Never discover via
	// the cross-namespace endpoint with a receiver identity.
	inventories := make([]*logPodInventory, len(cfg.KubernetesLogNamespaces))
	c.checkpointMu.Lock()
	if cycle.Err() != nil {
		c.checkpointMu.Unlock()
		return
	}
	ctx, stop := context.WithCancel(c.pipeline.ctx)
	c.cancelLogWatch = stop
	c.checkpointMu.Unlock()
	var active sync.WaitGroup
	c.podInventory = inventories
	c.stopInventory = func() { stop(); active.Wait() }
	for index, namespace := range cfg.KubernetesLogNamespaces {
		inventory := &logPodInventory{maxPods: logInventoryMaxPods / len(inventories)}
		inventories[index] = inventory
		active.Go(func() {
			inventory.run(ctx, c.client.CoreV1().Pods(namespace), opts, func(pod *corev1.Pod) bool {
				return pod.Spec.NodeName == cfg.KubernetesLogNodeName && pod.Namespace == namespace
			}, func(err error) {
				c.pipeline.kubernetesLogErrors.Add(1)
				c.pipeline.recordError(err)
			})
		})
	}
}

func (c *kubernetesLogCollector) stopPodInventory() {
	if c.stopInventory != nil {
		c.stopInventory()
		c.checkpointMu.Lock()
		c.cancelLogWatch = nil
		c.checkpointMu.Unlock()
		c.stopInventory, c.podInventory = nil, nil
	}
}

func (c *kubernetesLogCollector) collectCheckpointedCycle(ctx context.Context, loaded *bool) (outcome string, err error) {
	ctx, cancel := context.WithCancel(ctx)
	c.checkpointMu.Lock()
	c.cancelLogCycle = cancel
	c.checkpointMu.Unlock()
	defer func() {
		cancel()
		c.checkpointMu.Lock()
		c.cancelLogCycle = nil
		c.checkpointMu.Unlock()
	}()
	defer func() {
		at := c.logNow()
		c.pipeline.sourceObservationMu.Lock()
		defer c.pipeline.sourceObservationMu.Unlock()
		observation := &c.pipeline.sourceCheckpoint
		observation.Enabled, observation.State, observation.ObservedAt = true, outcome, at
		if outcome == "saved" {
			observation.LastSavedAt = at
		}
	}()
	state, acquired, err := c.acquireLogCollection(ctx)
	if err != nil {
		c.stopPodInventory()
		return "unavailable", err
	}
	if !acquired {
		c.stopPodInventory()
		return "standby", nil
	}
	if !*loaded {
		c.restored, c.replayFloor, c.replayFilter = state.Sources, state.ReplayFloor, state.ReplayFilter
		c.cohortVersion, c.cohorts, c.cohortReceiver = state.Version, state.Cohorts, state.Receiver
		*loaded = true
	}
	if c.pipeline.cfg.KubernetesLogSpoolDrainOnly {
		// Acquisition still checks the applicable Leases and renews on schedule.
		// The spool drainer can export already journaled records, but no
		// Pod inventory or CRI payload read may add work or advance a cursor.
		c.pipeline.kubernetesLogDiscoveryComplete.Store(0)
		return "draining", nil
	}
	c.startPodInventory(ctx)
	if !c.collectOnce(ctx) {
		// No positions changed. Reporting or writing a checkpoint here hid
		// discovery outages behind a fresh success timestamp and spent a CAS
		// on the same API during its outage. Acquisition still renews when due.
		if err := c.releaseFencedLogSpool(ctx.Err()); err != nil {
			c.stopPodInventory()
			return "unavailable", err
		}
		return "discovery_unavailable", nil
	}
	err = c.checkpointErr
	if err == nil {
		err = ctx.Err()
	}
	if err == nil {
		err = c.saveCheckpoint(ctx, false)
	}
	if err = c.releaseFencedLogSpool(err); err != nil {
		if errors.Is(err, errLogCheckpointOwnership) {
			c.stopPodInventory()
		}
		return "unavailable", err
	}
	return "saved", nil
}

func (c *kubernetesLogCollector) acquireLogCollection(ctx context.Context) (logCheckpointState, bool, error) {
	c.checkpointMu.Lock()
	defer c.checkpointMu.Unlock()
	checkCtx, cancel := context.WithTimeout(ctx, logCheckpointAPIBudget)
	defer cancel()
	state, acquired, err := c.checkpoint.acquire(checkCtx, c.logNow())
	if err == nil && acquired {
		if err = c.pipeline.acquireLogSpool(); err != nil {
			err = fmt.Errorf("open retained node log spool: %w", err)
		}
		c.leaseSuspended = false // authority was restored even if journal I/O failed
	}
	return state, acquired, c.releaseFencedLogSpoolLocked(err)
}

func (c *kubernetesLogCollector) releaseFencedLogSpool(err error) error {
	c.checkpointMu.Lock()
	defer c.checkpointMu.Unlock()
	return c.releaseFencedLogSpoolLocked(err)
}

func (c *kubernetesLogCollector) releaseFencedLogSpoolLocked(err error) error {
	if !c.leaseSuspended && !errors.Is(err, errLogCheckpointOwnership) && !c.checkpoint.lastRenewalExpired(c.logNow()) {
		return err
	}
	if c.cancelLogCycle != nil {
		c.cancelLogCycle()
	}
	if c.cancelLogWatch != nil {
		c.cancelLogWatch()
	}
	c.leaseSuspended = true
	// A running predecessor must not keep the file lock once a successor can
	// own the Lease. Closing leaves pending frames for the successor, and a
	// late acknowledgement on the closed journal cannot remove anything.
	return errors.Join(errLogCheckpointOwnership, err, c.pipeline.releaseLogSpool())
}

// Renew ownership even during a slow discovery/read cycle or a drain-only
// deployment. A heartbeat never changes the cursor, starts discovery or opens
// a standby spool. Keep the individual requests bounded on API failure.
func (c *kubernetesLogCollector) maintainLogLease(ctx context.Context) {
	c.checkpointMu.Lock()
	defer c.checkpointMu.Unlock()
	s := c.checkpoint
	if ctx.Err() != nil || c.leaseSuspended || !s.acquired || s.lease == nil {
		return
	}
	now := c.logNow()
	if !kubelease.Expired(*s.lease, now.Add(logLeaseRenewAhead)) {
		return
	}
	var err error
	if s.lastRenewalExpired(now) {
		err = errLogCheckpointOwnership
	} else {
		attempt, cancel := context.WithTimeout(ctx, logCheckpointAPIBudget)
		_, _, err = s.acquireWithRenewal(attempt, now, true)
		cancel()
	}
	// If the next bounded attempt could finish after expiry, stop source I/O
	// and close the journal now instead of racing a healthy successor.
	if ctx.Err() == nil && (errors.Is(err, errLogCheckpointOwnership) ||
		kubelease.Expired(*s.lease, c.logNow().Add(logLeaseHeartbeatTick+2*logCheckpointAPIBudget))) {
		err = c.releaseFencedLogSpoolLocked(errors.Join(errLogCheckpointOwnership, err))
		c.pipeline.kubernetesLogErrors.Add(1)
		c.pipeline.recordError(fmt.Errorf("renew Kubernetes log ownership: %w", err))
	}
}

func (c *kubernetesLogCollector) runCollectionLoop(collect func(context.Context)) {
	collect(c.pipeline.ctx)
	ticker := time.NewTicker(c.pipeline.cfg.KubernetesLogPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-c.pipeline.ctx.Done():
			return
		case <-ticker.C:
			collect(c.pipeline.ctx)
		}
	}
}

// collectOnce reports whether it obtained a complete inventory. Checkpoint
// persistence failures after discovery are reported separately.
func (c *kubernetesLogCollector) collectOnce(ctx context.Context) bool {
	c.checkpointErr = nil
	started := time.Now()
	ctx, cancel := context.WithDeadline(ctx, started.Add(c.pipeline.cfg.KubernetesLogPollInterval))
	defer cancel()
	targets, inventory, ok := c.kubernetesLogTargets(ctx, c.pipeline.cfg.KubernetesLogLabelSelector)
	c.pipeline.kubernetesLogDiscoveryComplete.Store(0)
	if !ok {
		c.pipeline.kubernetesLogCycleMillis.Store(time.Since(started).Milliseconds())
		return false
	}
	c.observeSelectedLogInventory(targets)
	c.pipeline.kubernetesLogDiscoveryComplete.Store(1)
	unique := targets[:0]
	seenTargets := map[string]bool{}
	now := c.logNow()
	c.cursorsMu.Lock()
	if c.cursors == nil {
		c.cursors = map[string]kubernetesLogCursor{}
	}
	for _, target := range targets {
		key := logTargetKey(target)
		if seenTargets[key] {
			continue
		}
		seenTargets[key] = true
		cur, exists := c.cursors[key]
		if !exists {
			// Initialize even deferred sources now: a rolling five-minute
			// lookback at their eventual first turn would silently lose the wait.
			cur = c.restoreCursor(key, now)
		}
		c.retryFailedDelivery(key, &cur)
		cur.Visited = now
		if finished := logTargetFinishedAt(target); !finished.IsZero() && finished.Before(cur.Time) {
			cur.Complete = true
		}
		c.cursors[key] = cur
		if cur.Complete {
			continue
		}
		unique = append(unique, target)
	}
	c.cursorsMu.Unlock()
	c.pruneInactiveLogCursors()
	if c.checkpoint != nil {
		// Discovery creates positions even for deferred sources. Save them before
		// any stream is opened; a crash during the first read must not recreate
		// a newer five-minute lower bound. Failed storage stops this cycle.
		if err := c.saveCheckpoint(ctx, false); err != nil {
			c.checkpointErr = err
			c.pipeline.kubernetesLogCycleMillis.Store(time.Since(started).Milliseconds())
			return true
		}
	}
	targets = unique
	// Resume by source identity rather than an array index, so insertion or
	// removal of earlier pods cannot repeatedly move the next source away.
	c.targetOffset = 0
	if len(targets) > 0 && c.nextTargetKey != "" {
		c.targetOffset = sort.Search(len(targets), func(i int) bool { return logTargetKey(targets[i]) >= c.nextTargetKey }) % len(targets)
	}
	c.cycleVisited.Store(0)
	c.cycleReads.Store(0)
	budget := int64(c.pipeline.cfg.KubernetesLogMaxLinesPerCycle)
	// Pull only what can enter the ordinary queue. Keep one exporter batch
	// of spare slots for concurrent OTLP traffic; critical capacity stays reserved.
	ordinaryLimit := int64(cap(c.pipeline.queue))
	if ordinaryLimit >= telemetryCriticalQueueReserveDivisor {
		ordinaryLimit -= ordinaryLimit / telemetryCriticalQueueReserveDivisor
	}
	spare := min(int64(c.pipeline.cfg.BatchSize), ordinaryLimit/telemetryReplayQueueReserveDivisor)
	available := max(int64(0), ordinaryLimit-c.pipeline.ordinaryQueuedSlots.Load()-spare)
	budget = min(budget, available)
	// Slot capacity alone cannot predict admission when log records vary in size.
	// Retain a byte reserve for concurrent live ingestion as well.
	if limit := c.pipeline.cfg.MemoryLimitBytes; limit > 0 {
		ordinaryBytes := limit - limit/telemetryCriticalQueueReserveDivisor
		if c.pipeline.queuedBytes.Load() >= ordinaryBytes-ordinaryBytes/telemetryReplayQueueReserveDivisor {
			budget = 0
		}
	}
	var remaining atomic.Int64
	remaining.Store(budget)
	workers := max(1, min(8, len(targets)))
	type indexedTarget struct {
		target   kubernetesLogTarget
		offset   int
		reserved int64
	}
	jobs := make(chan indexedTarget)
	completed := make(chan int, workers)
	// Reserve before opening a stream so a fast response cannot spend a slower
	// stream's share. Workers borrow only unreserved slots and refund unused ones.
	reservation := max(int64(1), min(int64(c.pipeline.cfg.BatchSize), budget/int64(workers)))
	var firstBlocked atomic.Int64
	firstBlocked.Store(int64(len(targets)))
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for job := range jobs {
				var local atomic.Int64
				local.Store(job.reserved)
				if c.collectReservedCursorTarget(ctx, job.target, &local, &remaining) {
					for old := firstBlocked.Load(); int64(job.offset) < old; old = firstBlocked.Load() {
						if firstBlocked.CompareAndSwap(old, int64(job.offset)) {
							break
						}
					}
				}
				remaining.Add(local.Load())
				completed <- job.offset
			}
		}()
	}
	priorityTargets := 0
	for _, target := range targets {
		if kubernetesLogPriorityTarget(target) {
			priorityTargets++
		}
	}
	scheduled := 0
	inFlight := 0
	selectedPods := map[string]bool{}
	for scheduled < len(targets) && ctx.Err() == nil {
		target := targets[(scheduled+c.targetOffset)%len(targets)]
		podKey := target.pod.Namespace + "/" + target.pod.Name + "/" + string(target.pod.UID)
		if !selectedPods[podKey] && len(selectedPods) >= c.pipeline.cfg.KubernetesLogMaxPods {
			break
		}
		grant := int64(0)
		if inFlight < workers {
			for left := remaining.Load(); left > 0; left = remaining.Load() {
				grant = min(reservation, left)
				if remaining.CompareAndSwap(left, left-grant) {
					break
				}
				grant = 0
			}
		}
		if grant > 0 {
			select {
			case jobs <- indexedTarget{target, scheduled, grant}:
				selectedPods[podKey] = true
				inFlight++
				scheduled++
			case <-ctx.Done():
				remaining.Add(grant)
			}
			continue
		}
		if inFlight == 0 {
			break
		}
		select {
		case <-completed:
			inFlight--
		case <-ctx.Done():
		}
	}
	close(jobs)
	for inFlight > 0 {
		<-completed
		inFlight--
	}
	wg.Wait()
	visited := c.cycleVisited.Load()
	catchupReads := 0
	if scheduled == len(targets) && remaining.Load() > 0 {
		// Every source received its first turn. Spend only the original unused
		// queue budget under the same deadline. An idle source is never polled twice.
		catchupReads = c.catchupCursorTargets(ctx, targets, &remaining)
	}
	// A request may have been scheduled before another worker spent the budget.
	// Resume at the first source that made no progress, including in-flight reads.
	if len(targets) > 0 {
		if resume := min(scheduled, int(firstBlocked.Load())); resume < len(targets) {
			c.targetOffset = (c.targetOffset + resume) % len(targets)
		} else {
			c.targetOffset = (c.targetOffset + 1) % len(targets)
		}
		c.nextTargetKey = logTargetKey(targets[c.targetOffset])
	}
	c.cursorsMu.Lock()
	var backlog, maxWait, backoffTargets int64
	effectivePods := map[string]bool{}
	for _, target := range targets {
		effectivePods[target.pod.Namespace+"/"+target.pod.Name] = true
		cur := c.cursors[logTargetKey(target)]
		if !cur.PendingAt.IsZero() {
			backlog = max(backlog, c.logNow().Sub(cur.PendingAt).Milliseconds())
		}
		lastRead := maxLogTime(cur.FirstObserved, cur.LastRead)
		if !lastRead.IsZero() {
			maxWait = max(maxWait, c.logNow().Sub(lastRead).Milliseconds())
		}
		if c.nodeRetries[target.pod.Spec.NodeName].blocksRead(c.logNow()) {
			backoffTargets++
		}
	}
	c.pipeline.kubernetesLogBacklogMillis.Store(backlog)
	c.pipeline.kubernetesLogDeferredTargets.Store(max(int64(0), int64(len(targets))-visited))
	c.pipeline.kubernetesLogEligiblePods.Store(int64(len(effectivePods)))
	c.pipeline.kubernetesLogEligibleTargets.Store(int64(len(targets)))
	c.pipeline.kubernetesLogUnstartedPods.Store(int64(inventory.unstartedPods))
	c.pipeline.kubernetesLogSelectedPods.Store(int64(len(selectedPods)))
	c.pipeline.kubernetesLogSelectedTargets.Store(int64(scheduled))
	c.pipeline.kubernetesLogReads.Store(c.cycleReads.Load())
	c.pipeline.kubernetesLogBackoffTargets.Store(backoffTargets)
	c.pipeline.kubernetesLogMaxWaitMillis.Store(maxWait)
	c.deliveries.pruneFailures(c.cursors)
	var backingOff int64
	for node, retry := range c.nodeRetries {
		if c.logNow().Sub(retry.Visited) > time.Hour {
			delete(c.nodeRetries, node)
			continue
		}
		if retry.Failures > 0 {
			backingOff++
		}
	}
	c.pipeline.kubernetesLogBackoffNodes.Store(backingOff)
	c.cursorsMu.Unlock()
	c.pipeline.kubernetesPriorityTargets.Store(int64(priorityTargets))
	c.pipeline.kubernetesLogPods.Store(int64(inventory.matchedPods))
	c.pipeline.kubernetesLogCycleMillis.Store(time.Since(started).Milliseconds())
	c.pipeline.sourceObservationMu.Lock()
	c.pipeline.sourceObservationCycle = logCycleObservation{At: started, Targets: len(targets), Scheduled: scheduled, Visited: visited, CatchupReads: catchupReads, InitialBudget: budget, RemainingBudget: remaining.Load(), PollMillis: c.pipeline.cfg.KubernetesLogPollInterval.Milliseconds(), PerSourceLimit: c.pipeline.cfg.KubernetesLogTailLines, CycleLimit: c.pipeline.cfg.KubernetesLogMaxLinesPerCycle}
	c.pipeline.sourceObservationMu.Unlock()
	return true
}

func (c *kubernetesLogCollector) observeSelectedLogInventory(targets []kubernetesLogTarget) {
	// Annotate only the bounded retained observation set; do not retain a second,
	// potentially unbounded copy of the discovered Kubernetes inventory.
	c.pipeline.sourceObservationMu.Lock()
	defer c.pipeline.sourceObservationMu.Unlock()
	for key, row := range c.pipeline.sourceObservations {
		row.SelectedInventoryState = "absent"
		c.pipeline.sourceObservations[key] = row
	}
	for _, target := range targets {
		key := logTargetKey(target)
		if row, ok := c.pipeline.sourceObservations[key]; ok {
			row.SelectedInventoryState = "present"
			c.pipeline.sourceObservations[key] = row
		}
	}
	c.pipeline.sourceInventoryObservedAt = c.logNow()
	c.pipeline.sourceInventoryTargetCount = len(targets)
}

// Prune before the admission checkpoint, not only after a successful read cycle.
// A cache TTL can retire delivery-acknowledged completed sources, never unread
// or pending sources. Capacity compaction uses a conservative replay floor.
func (c *kubernetesLogCollector) pruneInactiveLogCursors() {
	c.cursorsMu.Lock()
	defer c.cursorsMu.Unlock()
	for key, cur := range c.cursors {
		if c.logNow().Sub(cur.Visited) > time.Hour && (c.checkpoint == nil || cur.Complete && c.deliveries.sourceDelivered(key)) {
			delete(c.cursors, key)
		}
	}
	for key, position := range c.restored {
		if position.Complete && c.logNow().Sub(time.Unix(position.Visited, 0)) > time.Hour {
			delete(c.restored, key)
		}
	}
}

func (c *kubernetesLogCollector) catchupCursorTargets(ctx context.Context, targets []kubernetesLogTarget, remaining *atomic.Int64) int {
	reads := 0
	for reads < 8 && remaining.Load() > 0 && ctx.Err() == nil {
		progress := false
		for i := range targets {
			if reads >= 8 || remaining.Load() <= 0 || ctx.Err() != nil {
				break
			}
			target := targets[(i+c.targetOffset)%len(targets)]
			key := logTargetKey(target)
			c.cursorsMu.Lock()
			cur := c.cursors[key]
			retry := c.nodeRetries[target.pod.Spec.NodeName]
			c.cursorsMu.Unlock()
			if cur.PendingAt.IsZero() || cur.Complete {
				continue
			}
			// A blocked node can have many pending sources. Preserve their
			// cursors without spending the healthy sources' catch-up reads.
			now := c.logNow()
			if now.Before(cur.NextAttempt) || retry.blocksRead(now) {
				continue
			}
			before := remaining.Load()
			c.collectCursorTarget(ctx, target, remaining)
			reads++
			progress = progress || remaining.Load() < before
		}
		if !progress {
			break
		}
	}
	return reads
}

type kubernetesLogInventory struct {
	matchedPods   int
	unstartedPods int
}

func (c *kubernetesLogCollector) logPodListOptions(labelSelector string) metav1.ListOptions {
	cfg := c.pipeline.cfg
	opts := metav1.ListOptions{Limit: 500, LabelSelector: strings.TrimSpace(labelSelector)}
	if cfg.KubernetesLogNodeName != "" && !cfg.KubernetesLogOtherNodesViaAPI {
		opts.FieldSelector = fields.OneTermEqualSelector("spec.nodeName", cfg.KubernetesLogNodeName).String()
	}
	return opts
}

func (c *kubernetesLogCollector) kubernetesLogTargets(ctx context.Context, labelSelector string) ([]kubernetesLogTarget, kubernetesLogInventory, bool) {
	cfg := c.pipeline.cfg
	listOptions := c.logPodListOptions(labelSelector)
	nodeOnly := listOptions.FieldSelector != ""
	c.deduper.Prune(time.Now().UTC().Add(-kubernetesLogDedupWindow))
	inventory := kubernetesLogInventory{}
	targets := []kubernetesLogTarget{}
	addPods := func(pods []corev1.Pod) {
		for _, pod := range pods {
			if nodeOnly && pod.Spec.NodeName != cfg.KubernetesLogNodeName {
				continue
			}
			if cohort, delegated := c.cohorts[pod.Spec.NodeName]; delegated && cohort.includesNamespace(pod.Namespace) {
				continue
			}
			if !kubernetesLogNamespaceAllowed(pod.Namespace, cfg.KubernetesLogNamespaces, cfg.KubernetesLogNamespacePrefixes) {
				continue
			}
			inventory.matchedPods++
			before := len(targets)
			statuses := logStatusesByName(pod)
			for _, container := range kubernetesLogContainerNames(pod) {
				status, ok := statuses[container]
				if !ok {
					continue
				}
				if status.State.Running != nil || status.State.Terminated != nil {
					targets = append(targets, kubernetesLogTarget{pod: pod, container: container})
				}
				// A replacement waiting to start can still have unread logs from
				// its previous process, especially during CrashLoopBackOff.
				if status.LastTerminationState.Terminated != nil {
					targets = append(targets, kubernetesLogTarget{pod: pod, container: container, previous: true})
				}
			}
			if len(targets) == before {
				inventory.unstartedPods++
			}
		}
	}
	if c.podInventory != nil {
		if len(c.podInventory) == 0 {
			return nil, inventory, false
		}
		for _, scope := range c.podInventory {
			pods, err := scope.snapshot()
			if err != nil {
				// Incomplete discovery must not produce a partially advanced
				// checkpoint or a false healthy-empty cycle.
				return nil, kubernetesLogInventory{}, false
			}
			addPods(pods)
		}
	} else if nodeOnly {
		// A dedicated receiver may not use another source of Pod identities,
		// including a synchronous list while its authorized watches are down.
		return nil, kubernetesLogInventory{}, false
	} else {
		for {
			pods, err := c.client.CoreV1().Pods("").List(ctx, listOptions)
			if err != nil {
				if ctx.Err() == nil {
					c.pipeline.kubernetesLogErrors.Add(1)
					c.pipeline.recordError(fmt.Errorf("list Kubernetes pods for log collection: %w", err))
				}
				return nil, inventory, false
			}
			addPods(pods.Items)
			if pods.Continue == "" {
				break
			}
			listOptions.Continue = pods.Continue
		}
	}
	sort.Slice(targets, func(i, j int) bool { return logTargetKey(targets[i]) < logTargetKey(targets[j]) })
	return targets, inventory, true
}

func logStatusesByName(pod corev1.Pod) map[string]*corev1.ContainerStatus {
	init, app, ephemeral := pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses, pod.Status.EphemeralContainerStatuses
	out := make(map[string]*corev1.ContainerStatus, len(init)+len(app)+len(ephemeral))
	for _, statuses := range [][]corev1.ContainerStatus{init, app, ephemeral} {
		for i := range statuses {
			s := &statuses[i]
			if previous := out[s.Name]; previous == nil || (previous.LastTerminationState.Terminated == nil && s.LastTerminationState.Terminated != nil) {
				// Current state uses the first status in Kubernetes order.
				// If API data ever contains a duplicate with a previous
				// termination, keep that evidence independently.
				if previous != nil {
					v := *previous
					v.LastTerminationState = s.LastTerminationState
					s = &v
				}
				out[s.Name] = s
			}
		}
	}
	return out
}

func (c *kubernetesLogCollector) kubernetesLogLinesPerContainer(targetCount int) int {
	cfg := c.pipeline.cfg
	tailLines := int(cfg.KubernetesLogTailLines)
	if tailLines <= 0 {
		tailLines = int(DefaultKubernetesLogTailLines)
	}
	if targetCount <= 0 || cfg.KubernetesLogMaxLinesPerCycle <= 0 {
		return tailLines
	}
	fairShare := cfg.KubernetesLogMaxLinesPerCycle / targetCount
	if cfg.KubernetesLogMaxLinesPerCycle%targetCount != 0 {
		fairShare++
	}
	if fairShare < 1 {
		fairShare = 1
	}
	if fairShare > tailLines {
		return tailLines
	}
	return fairShare
}

func kubernetesLogTailLinesForRequest(cfg Config, maxLines int) int64 {
	tailLines := cfg.KubernetesLogTailLines
	if tailLines <= 0 {
		tailLines = DefaultKubernetesLogTailLines
	}
	if maxLines <= 0 {
		return 0
	}
	if int64(maxLines) < tailLines {
		return int64(maxLines)
	}
	return tailLines
}

func (c *kubernetesLogCollector) ingestLogStream(ctx context.Context, stream io.Reader, pod corev1.Pod, container string, maxLines int) int {
	return c.ingestLogStreamResult(ctx, stream, pod, container, maxLines).ingested
}

func (c *kubernetesLogCollector) ingestLogStreamResult(ctx context.Context, stream io.Reader, pod corev1.Pod, container string, maxLines int) kubernetesLogIngestResult {
	scanner := bufio.NewScanner(stream)
	scanner.Buffer(make([]byte, 0, min(64<<10, c.pipeline.cfg.KubernetesLogMaxLineBytes+64)), c.pipeline.cfg.KubernetesLogMaxLineBytes+64)
	attrs := kubernetesLogAttributes(pod, container)
	source := "kubernetes://" + pod.Namespace + "/" + pod.Name + "/" + container
	ingested := 0
	scanned := 0
	for scanner.Scan() {
		select {
		case <-ctx.Done():
			return kubernetesLogIngestResult{scanned: scanned}
		default:
		}
		if scanned >= maxLines {
			break
		}
		scanned++
		timestamp, message := splitKubernetesLogLine(scanner.Text())
		priority := kubernetesLogPriorityMessage(message)
		key := kubernetesLogDedupKey(pod.Namespace, pod.Name, container, timestamp, message)
		if c.deduper.Seen(key, time.Now().UTC()) {
			continue
		}
		if c.pipeline.IngestLogLineWithAttributes(ctx, source, message, attrs, timestamp) {
			c.pipeline.kubernetesLogLines.Add(1)
			if priority {
				c.pipeline.kubernetesPriorityLines.Add(1)
			}
			ingested++
		}
	}
	if err := scanner.Err(); err != nil {
		if ctx.Err() != nil {
			return kubernetesLogIngestResult{ingested: ingested, scanned: scanned}
		}
		c.pipeline.kubernetesLogErrors.Add(1)
		c.pipeline.recordError(fmt.Errorf("scan Kubernetes logs for %s/%s/%s: %w", pod.Namespace, pod.Name, container, err))
	}
	return kubernetesLogIngestResult{ingested: ingested, scanned: scanned}
}

func kubernetesLogPriorityTarget(target kubernetesLogTarget) bool {
	if strings.EqualFold(strings.TrimSpace(target.pod.Labels[kubernetesLabelComponent]), "api") {
		return strings.EqualFold(strings.TrimSpace(target.container), "api")
	}
	if !strings.EqualFold(strings.TrimSpace(target.pod.Labels[kubernetesLabelRolloutSubsystem]), kubernetesPublicDataPlane) {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(target.container)) {
	case "edge", "edge-front":
		return true
	default:
		return false
	}
}

func kubernetesLogPriorityMessage(message string) bool {
	payload, ok := structuredLogJSONPayload(message)
	if !ok {
		return false
	}
	fields := map[string]any{}
	if err := json.Unmarshal([]byte(payload), &fields); err != nil {
		return false
	}
	for _, key := range []string{"fugue_table", "table"} {
		if table, ok := fields[key].(string); ok {
			switch strings.ToLower(strings.TrimSpace(table)) {
			case "request_fact", "request_facts":
				return true
			}
		}
	}
	eventType, _ := fields["event_type"].(string)
	switch strings.ToLower(strings.TrimSpace(eventType)) {
	case "request_fact", "request_summary", "edge_route_decision", "edge_route_decision_material_missing", "edge_request_body_buffer_slow", "edge_request_body_buffer_progress", "edge_front_tcp_connection":
		return true
	default:
		return false
	}
}

func kubernetesLogNamespaceAllowed(namespace string, exact []string, prefixes []string) bool {
	namespace = strings.TrimSpace(namespace)
	if namespace == "" {
		return false
	}
	if len(exact) == 0 && len(prefixes) == 0 {
		return true
	}
	for _, candidate := range exact {
		if namespace == candidate {
			return true
		}
	}
	for _, prefix := range prefixes {
		if prefix != "" && strings.HasPrefix(namespace, prefix) {
			return true
		}
	}
	return false
}

func kubernetesLogContainerNames(pod corev1.Pod) []string {
	seen := map[string]struct{}{}
	names := make([]string, 0, len(pod.Spec.InitContainers)+len(pod.Spec.Containers)+len(pod.Spec.EphemeralContainers))
	add := func(name string) {
		name = strings.TrimSpace(name)
		if name == "" {
			return
		}
		if _, ok := seen[name]; ok {
			return
		}
		seen[name] = struct{}{}
		names = append(names, name)
	}
	for _, container := range pod.Spec.InitContainers {
		add(container.Name)
	}
	for _, container := range pod.Spec.Containers {
		add(container.Name)
	}
	for _, container := range pod.Spec.EphemeralContainers {
		add(container.Name)
	}
	sort.Strings(names)
	return names
}

func kubernetesContainerHasLogs(pod corev1.Pod, container string) bool {
	for _, status := range kubernetesLogContainerStatuses(pod) {
		if status.Name == container {
			return status.State.Running != nil || status.State.Terminated != nil
		}
	}
	return false
}

func kubernetesLogContainerStatuses(pod corev1.Pod) []corev1.ContainerStatus {
	statuses := make([]corev1.ContainerStatus, 0, len(pod.Status.InitContainerStatuses)+len(pod.Status.ContainerStatuses)+len(pod.Status.EphemeralContainerStatuses))
	statuses = append(statuses, pod.Status.InitContainerStatuses...)
	statuses = append(statuses, pod.Status.ContainerStatuses...)
	statuses = append(statuses, pod.Status.EphemeralContainerStatuses...)
	return statuses
}

func isBenignKubernetesLogReadError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, os.ErrNotExist) {
		return true
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "not found") ||
		strings.Contains(message, "no such file or directory") ||
		strings.Contains(message, "is terminated") ||
		strings.Contains(message, "is waiting to start")
}

func kubernetesLogAttributes(pod corev1.Pod, container string) map[string]string {
	labels := pod.Labels
	attrs := map[string]string{
		"namespace": pod.Namespace,
		"pod":       pod.Name,
		"container": container,
	}
	copyLabel := func(labelKey, attrKey string) {
		if value := strings.TrimSpace(labels[labelKey]); value != "" {
			attrs[attrKey] = value
		}
	}
	copyLabel(kubernetesLabelFugueTenantID, "tenant_id")
	copyLabel(kubernetesLabelFugueProjectID, "project_id")
	copyLabel(kubernetesLabelFugueAppID, "app_id")
	if attrs["app_id"] == "" {
		copyLabel(kubernetesLabelFugueOwnerAppID, "app_id")
	}
	copyLabel(kubernetesLabelFugueOwnerAppID, "owner_app_id")
	copyLabel(kubernetesLabelFugueRuntimeID, "runtime_id")
	if component := strings.TrimSpace(labels[kubernetesLabelComponent]); component != "" {
		attrs["component"] = component
	} else if component := strings.TrimSpace(labels[kubernetesLabelBackingServiceType]); component != "" {
		attrs["component"] = component
	} else if name := strings.TrimSpace(labels[kubernetesLabelName]); name != "" {
		attrs["component"] = name
	} else {
		attrs["component"] = container
	}
	return attrs
}

func splitKubernetesLogLine(line string) (time.Time, string) {
	line = strings.TrimRight(line, "\r\n")
	rawTimestamp, message, ok := strings.Cut(line, " ")
	if !ok {
		return time.Time{}, line
	}
	timestamp, err := time.Parse(time.RFC3339Nano, rawTimestamp)
	if err != nil {
		return time.Time{}, line
	}
	return timestamp.UTC(), message
}

func kubernetesLogDedupKey(namespace, pod, container string, timestamp time.Time, message string) [sha256.Size]byte {
	digest := sha256.New()
	for _, value := range []string{namespace, pod, container, timestamp.UTC().Format(time.RFC3339Nano), message} {
		_, _ = io.WriteString(digest, value)
		_, _ = digest.Write([]byte{0})
	}
	var key [sha256.Size]byte
	copy(key[:], digest.Sum(nil))
	return key
}

type logLineDeduper struct {
	mu      sync.Mutex
	maxSize int
	seen    map[[sha256.Size]byte]time.Time
	order   []logLineDedupEntry
}

type logLineDedupEntry struct {
	key    [sha256.Size]byte
	seenAt time.Time
}

func newLogLineDeduper(maxSize int) *logLineDeduper {
	if maxSize < 1 {
		maxSize = 1
	}
	return &logLineDeduper{maxSize: maxSize, seen: map[[sha256.Size]byte]time.Time{}, order: make([]logLineDedupEntry, 0, maxSize)}
}

func (d *logLineDeduper) Seen(key [sha256.Size]byte, now time.Time) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.seen[key]; ok {
		return true
	}
	if len(d.seen) >= d.maxSize {
		d.pruneLocked(now.Add(-kubernetesLogDedupWindow))
	}
	for len(d.seen) >= d.maxSize && len(d.order) > 0 {
		oldest := d.order[0]
		d.order = d.order[1:]
		if seenAt, ok := d.seen[oldest.key]; ok && seenAt.Equal(oldest.seenAt) {
			delete(d.seen, oldest.key)
		}
	}
	d.seen[key] = now
	d.order = append(d.order, logLineDedupEntry{key: key, seenAt: now})
	return false
}

func (d *logLineDeduper) Prune(cutoff time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.pruneLocked(cutoff)
}

func (d *logLineDeduper) pruneLocked(cutoff time.Time) {
	retained := d.order[:0]
	for _, entry := range d.order {
		if entry.seenAt.Before(cutoff) {
			if seenAt, ok := d.seen[entry.key]; ok && seenAt.Equal(entry.seenAt) {
				delete(d.seen, entry.key)
			}
			continue
		}
		retained = append(retained, entry)
	}
	d.order = retained
}
