package observability

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"fugue/internal/testkit"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	coordinationclient "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/client-go/rest"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Enforce the API's actual resourceVersion precondition. The client-go object
// tracker does not enforce it and would hide a stale-writer regression.
type checkpointLeaseAPI struct {
	coordinationclient.LeaseInterface
	mu        sync.Mutex
	lease     *coordinationv1.Lease
	revision  int
	err       error
	updateErr error
}

func (a *checkpointLeaseAPI) Get(context.Context, string, metav1.GetOptions) (*coordinationv1.Lease, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.err != nil {
		return nil, a.err
	}
	if a.lease == nil {
		return nil, apierrors.NewNotFound(schema.GroupResource{Group: "coordination.k8s.io", Resource: "leases"}, "cursor")
	}
	return a.lease.DeepCopy(), nil
}

func (a *checkpointLeaseAPI) Create(_ context.Context, lease *coordinationv1.Lease, _ metav1.CreateOptions) (*coordinationv1.Lease, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.err != nil {
		return nil, a.err
	}
	if a.lease != nil {
		return nil, apierrors.NewAlreadyExists(schema.GroupResource{Resource: "leases"}, lease.Name)
	}
	a.revision++
	a.lease = lease.DeepCopy()
	a.lease.ResourceVersion = strconv.Itoa(a.revision)
	return a.lease.DeepCopy(), nil
}

func (a *checkpointLeaseAPI) Update(_ context.Context, lease *coordinationv1.Lease, _ metav1.UpdateOptions) (*coordinationv1.Lease, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.err != nil {
		return nil, a.err
	}
	if a.updateErr != nil {
		return nil, a.updateErr
	}
	if a.lease == nil {
		return nil, apierrors.NewNotFound(schema.GroupResource{Resource: "leases"}, lease.Name)
	}
	if a.lease.ResourceVersion != lease.ResourceVersion {
		return nil, apierrors.NewConflict(schema.GroupResource{Resource: "leases"}, lease.Name, errors.New("stale resourceVersion"))
	}
	a.revision++
	a.lease = lease.DeepCopy()
	a.lease.ResourceVersion = strconv.Itoa(a.revision)
	return a.lease.DeepCopy(), nil
}

func checkpointStore(t *testing.T, api *checkpointLeaseAPI) *logCheckpoint {
	t.Helper()
	store := testkit.Must(newLogCheckpoint(api, "system", "log-cursors"))(t)
	return store
}

func TestLogCheckpointProgressMetricSeparatesSuccessFromReadiness(t *testing.T) {
	const metric = "fugue_telemetry_pipeline_kubernetes_log_checkpoint_last_saved_timestamp_seconds "
	p := NewPipeline(Config{KubernetesLogsEnabled: true, LogCheckpointName: "log-cursors", LogCheckpointNamespace: "system"}, nil)
	testkit.Require(t, strings.Contains(p.PrometheusMetrics(), "\n"+metric+"0\n"), "a running but not yet saving collector must report zero")
	p.sourceCheckpoint.LastSavedAt = time.Unix(123, 0)
	p.sourceCheckpoint.State = "unavailable"
	testkit.Require(t, strings.Contains(p.PrometheusMetrics(), "\n"+metric+"123\n"), "a failed cycle must not advance or clear the last success timestamp")
	p = NewPipeline(Config{}, nil)
	testkit.Require(t, !strings.Contains(p.PrometheusMetrics(), metric), "an exporter without a configured log checkpoint must not emit the metric")
}

func TestLogCheckpointDiscoveryFailureDoesNotReportFreshCoverageOrWriteProgress(t *testing.T) {
	lease := &checkpointLeaseAPI{}
	var failDiscovery atomic.Bool
	c, p := coverageCollector(t, Config{Enabled: true, KubernetesLogNamespaces: []string{"ns"}}, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/pods" {
			t.Errorf("unexpected log read: %s", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if failDiscovery.Load() {
			w.WriteHeader(http.StatusForbidden)
			_ = json.NewEncoder(w).Encode(metav1.Status{Code: http.StatusForbidden, Reason: metav1.StatusReasonForbidden})
			return
		}
		_ = json.NewEncoder(w).Encode(corev1.PodList{})
	})
	c.checkpoint = checkpointStore(t, lease)
	c.checkpoint.preReadBudget = 20 * time.Second
	c.deliveries = &logDeliveryTracker{}
	now := time.Now().UTC().Truncate(time.Second)
	c.clock = func() time.Time { return now }
	var loaded bool
	if outcome, err := c.collectCheckpointedCycle(t.Context(), &loaded); err != nil || outcome != "saved" {
		t.Fatalf("healthy cycle: outcome=%s err=%v", outcome, err)
	}
	previous, revision := p.sourceCheckpoint.LastSavedAt, lease.revision
	failDiscovery.Store(true)
	now = now.Add(15 * time.Second)
	if outcome, err := c.collectCheckpointedCycle(t.Context(), &loaded); err != nil || outcome != "discovery_unavailable" {
		t.Fatalf("failed discovery: outcome=%s err=%v", outcome, err)
	}
	testkit.Requiref(t, !(lease.revision != revision || !p.sourceCheckpoint.LastSavedAt.Equal(previous) || p.sourceCheckpoint.State != "discovery_unavailable" || p.kubernetesLogDiscoveryComplete.Load() != 0), "failed discovery changed coverage proof or committed positions: state=%+v revision=%d", p.sourceCheckpoint, lease.revision)
	// The same outage must not stop time-due ownership renewal. This is one
	// renewal, not an additional cursor write or evidence of coverage.
	now = now.Add(30 * time.Second)
	if outcome, err := c.collectCheckpointedCycle(t.Context(), &loaded); err != nil || outcome != "discovery_unavailable" {
		t.Fatalf("failed discovery when renewal is due: outcome=%s err=%v", outcome, err)
	}
	testkit.Requiref(t, !(lease.revision != revision+1 || !p.sourceCheckpoint.LastSavedAt.Equal(previous)), "ownership renewal and coverage were conflated: state=%+v revision=%d", p.sourceCheckpoint, lease.revision)
	failDiscovery.Store(false)
	now = now.Add(15 * time.Second)
	if outcome, err := c.collectCheckpointedCycle(t.Context(), &loaded); err != nil || outcome != "saved" ||
		!p.sourceCheckpoint.LastSavedAt.Equal(now) || p.kubernetesLogDiscoveryComplete.Load() != 1 {
		t.Fatalf("recovery not reported: outcome=%s err=%v state=%+v", outcome, err, p.sourceCheckpoint)
	}
}

func TestLogCheckpointReusesLeaseOnlyWithSufficientTimeBeforePreReadSave(t *testing.T) {
	api := &checkpointLeaseAPI{}
	store := checkpointStore(t, api)
	store.preReadBudget = 20 * time.Second
	now := time.Now().UTC()
	ctx := t.Context()
	state, acquired, err := store.acquire(ctx, now)
	testkit.Require(t, !(err != nil || !acquired), acquired, err)
	initial := api.revision
	if _, acquired, err := store.acquire(ctx, now.Add(15*time.Second)); err != nil || !acquired || api.revision != initial {
		t.Fatalf("healthy lease should skip the first write: acquired=%v err=%v writes=%d", acquired, err, api.revision)
	}
	if err := store.save(ctx, state, now.Add(20*time.Second), false); err != nil || api.revision != initial+1 {
		t.Fatalf("pre-read save still must renew: %v writes=%d", err, api.revision)
	}
	if _, acquired, err := store.acquire(ctx, now.Add(60*time.Second)); err != nil || !acquired || api.revision != initial+2 {
		t.Fatalf("lease without margin must renew: acquired=%v err=%v writes=%d", acquired, err, api.revision)
	}
	if _, acquired, err := store.acquire(ctx, now.Add(75*time.Second)); err != nil || !acquired || api.revision != initial+2 {
		t.Fatalf("healthy lease should skip renewal: acquired=%v err=%v writes=%d", acquired, err, api.revision)
	}
	if _, acquired, err := checkpointStore(t, api).acquire(ctx, now.Add(121*time.Second)); err != nil || !acquired {
		t.Fatalf("successor failed to acquire after expiry: acquired=%v err=%v", acquired, err)
	}
	testkit.ErrIs(t, store.save(ctx, state, now.Add(122*time.Second), false), errLogCheckpointOwnership, "skipping the first write must not let the previous writer commit")
}

func TestLogCheckpointFencesPausedPredecessorAndPreservesStateOnTakeover(t *testing.T) {
	api := &checkpointLeaseAPI{}
	a, b := checkpointStore(t, api), checkpointStore(t, api)
	now := time.Now().UTC()
	state, acquired, err := a.acquire(t.Context(), now)
	testkit.Require(t, !(err != nil || !acquired), acquired, err)
	key := logCheckpointKey("synthetic-source")
	state.Sources[key] = logCheckpointPosition{Time: now.Add(-20 * time.Minute).UnixNano(), Visited: now.Unix()}
	mustNoErr(t, a.save(t.Context(), state, now, false))
	if _, acquired, err := b.acquire(t.Context(), now.Add(30*time.Second)); err != nil || acquired {
		t.Fatal("live owner was replaced", acquired, err)
	}
	recovered, acquired, err := b.acquire(t.Context(), now.Add(61*time.Second))
	testkit.Require(t, !(err != nil || !acquired || !reflect.DeepEqual(recovered, state)), "expired owner lost recovery state", recovered, err)
	state.Sources[key] = logCheckpointPosition{Time: now.UnixNano(), Visited: now.Unix()}
	if err := a.save(t.Context(), state, now.Add(62*time.Second), false); !errors.Is(err, errLogCheckpointOwnership) {
		t.Fatal("paused predecessor overwrote successor", err)
	}
	if _, _, err := a.acquire(t.Context(), now.Add(123*time.Second)); !errors.Is(err, errLogCheckpointOwnership) {
		t.Fatal("fenced predecessor reacquired old in-memory cursors", err)
	}
	mustNoErr(t, b.save(t.Context(), recovered, now.Add(62*time.Second), true))
	c := checkpointStore(t, api)
	if actual, acquired, err := c.acquire(t.Context(), now.Add(63*time.Second)); err != nil || !acquired || !reflect.DeepEqual(actual, recovered) {
		t.Fatal("graceful release did not hand over immediately", actual, err)
	}
}

func TestLogCheckpointRejectsCorruptionStorageFailureAndOverflowWithoutWriting(t *testing.T) {
	api := &checkpointLeaseAPI{}
	s := checkpointStore(t, api)
	now := time.Now().UTC()
	state, ok, err := s.acquire(t.Context(), now)
	testkit.Require(t, !(err != nil || !ok), err)
	before := api.lease.DeepCopy()
	for i := 0; i <= logCheckpointSources; i++ {
		state.Sources[logCheckpointKey(fmt.Sprint(i))] = logCheckpointPosition{Time: now.UnixNano(), Visited: now.Unix()}
	}
	if err := s.save(t.Context(), state, now, false); err == nil || !reflect.DeepEqual(api.lease, before) {
		t.Fatal("oversized checkpoint was written", err)
	}
	api.err = errors.New("storage offline")
	if _, ok, err := s.acquire(t.Context(), now); err == nil || ok {
		t.Fatal("storage error reset the frontier")
	}
	api.err = nil
	api.lease.Annotations[logCheckpointAnnotation] = `{"v":999,"s":{}}`
	before = api.lease.DeepCopy()
	if _, ok, err := checkpointStore(t, api).acquire(t.Context(), now.Add(time.Hour)); err == nil || ok || !reflect.DeepEqual(api.lease, before) {
		t.Fatal("unknown schema reset the frontier")
	}
	for _, raw := range []string{`{}`, `{"v":1,"s":null}`, `{"v":1,"s":{"invalid":[1,0,1]}}`, strings.Repeat(" ", logCheckpointLimit+1)} {
		testkit.WantErr(t, testkit.Err(decodeLogCheckpoint(raw)), "invalid checkpoint accepted")
	}
}

func TestLogCheckpointRestoresBacklogBeyondFiveMinutesFromRetainedFiles(t *testing.T) {
	c, target, rotated, _ := rotationFixture(t, 10, "A stdout F before\nB stdout F retained\n", "C stdout F after\n")
	c.deliveries = &logDeliveryTracker{}
	rotationPoll(t, c, target)
	state := testkit.Must(c.checkpointState())(t)
	persisted, _ := json.Marshal(state)
	// The admitted boundary is still unexported, so the durable cursor must
	// replay it rather than treating queue admission as an acknowledgement.
	rotated.Store(true)
	replacement := newKubernetesLogCollectorWithClient(NewPipeline(c.pipeline.cfg, nil), c.client)
	replacement.restored = state.Sources
	replacement.clock = func() time.Time { return time.Now().UTC().Add(20 * time.Minute) }
	rotationPoll(t, replacement, target)
	if got := rotationMessages(t, replacement.pipeline); !reflect.DeepEqual(got, []string{"before", "retained", "after"}) {
		t.Fatal("restart silently reset to the newest five minutes", got)
	}
	testkit.Require(t, replacement.pipeline.kubernetesLogCursorGaps.Load() == 0, "retained boundary was incorrectly reported missing")
	// A missing persisted witness remains a real gap after process replacement.
	other, otherTarget, otherRotated, _ := rotationFixture(t, 10, "B stdout F retained\n", "C stdout F after\n")
	reloaded := testkit.Must(decodeLogCheckpoint(string(persisted)))(t)
	other.restored = reloaded.Sources
	otherRotated.Store(true)
	rotationPoll(t, other, otherTarget)
	testkit.Require(t, other.pipeline.kubernetesLogCursorGaps.Load() == 1, "restart erased the missing-boundary evidence")
}

func TestLogCheckpointReplayKeepsEqualTimestampOccurrencesAcrossBudgets(t *testing.T) {
	c, target, rotated, _ := rotationFixture(t, 1, "A stdout F before\nA stdout F before\nB stdout F retained\n", "C stdout F after\n")
	rotationPoll(t, c, target)
	key := logTargetKey(target)
	cur := c.cursors[key]
	cur.Boundary[sha256.Sum256([]byte("before"))] = 2
	c.cursors[key] = cur
	state := testkit.Must(c.checkpointState())(t)
	replacement := newKubernetesLogCollectorWithClient(NewPipeline(c.pipeline.cfg, nil), c.client)
	replacement.restored = state.Sources
	rotated.Store(true)
	for range 6 {
		rotationPoll(t, replacement, target)
	}
	if got := rotationMessages(t, replacement.pipeline); !reflect.DeepEqual(got, []string{"before", "before", "retained", "after"}) {
		t.Fatal("restart witness was used as a delivery acknowledgement or multiplicity changed", got)
	}
	testkit.Require(t, !(replacement.pipeline.kubernetesLogCursorGaps.Load() != 0 || replacement.cursors[key].RecoveringRotation), "budgeted recovery fabricated a gap or never completed")
}

func TestLogCheckpointKeepsUndiscoveredUnreadFrontierBeyondInactiveCacheTTL(t *testing.T) {
	now := time.Now().UTC()
	key := logCheckpointKey("undiscovered-source")
	position := logCheckpointPosition{Time: now.Add(-3 * time.Hour).UnixNano(), Visited: now.Add(-2 * time.Hour).Unix()}
	c := &kubernetesLogCollector{pipeline: NewPipeline(Config{}, nil), clock: func() time.Time { return now }, restored: map[string]logCheckpointPosition{key: position}}
	state, err := c.checkpointState()
	testkit.Require(t, !(err != nil || state.Sources[key].Time != position.Time), "inactive cache TTL silently discarded a durable unread frontier", state, err)
}

func TestLogCheckpointCancelledExporterLeavesQueuedFrontierPinned(t *testing.T) {
	p := NewPipeline(Config{Enabled: true, BatchSize: 1, RetryMaxAttempts: 1}, nil)
	entered := make(chan struct{})
	var once sync.Once
	p.exporter = exportObservationTestExporter{name: "blocked", run: func(ctx context.Context, _ []Event) error {
		once.Do(func() { close(entered) })
		<-ctx.Done()
		return ctx.Err()
	}}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	mustNoErr(t, p.Start(ctx))
	now := time.Now().UTC()
	c := &kubernetesLogCollector{pipeline: p, deliveries: &logDeliveryTracker{}, cursors: map[string]kubernetesLogCursor{"source": {Time: now, Visited: now}}}
	at := now.Add(-20 * time.Minute)
	testkit.Require(t, p.ingestLogLineWithDelivery(ctx, "source", "first", nil, at, true, nil, c.deliveries.begin("source", at)), "admission failed")
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("export did not start")
	}
	testkit.Require(t, p.ingestLogLineWithDelivery(ctx, "source", "queued", nil, at.Add(time.Second), true, nil, c.deliveries.begin("source", at.Add(time.Second))), "queue admission failed")
	cancel()
	mustNoErr(t, p.Stop(t.Context()))
	state, err := c.checkpointState()
	testkit.Require(t, !(err != nil || state.Sources[logCheckpointKey("source")].Time != at.UnixNano()), "cancellation persisted an unacknowledged record as delivered", state, err)
}

func TestDeliveryFrontierWaitsForEveryExporterAndRetriesFailedCompletedSources(t *testing.T) {
	now := time.Now().UTC()
	tracker := &logDeliveryTracker{}
	first := tracker.begin("source", now)
	second := tracker.begin("source", now.Add(time.Second))
	first.finish(false)
	testkit.Require(t, tracker.takeFailure("source").IsZero(), "replayed before other batches finished")
	second.finish(true)
	testkit.Require(t, tracker.floors()["source"].Equal(now), "failed export advanced the durable frontier")
	cur := kubernetesLogCursor{Time: now.Add(time.Minute), Complete: true}
	c := &kubernetesLogCollector{deliveries: tracker}
	c.retryFailedDelivery("source", &cur)
	testkit.Require(t, !(cur.Complete || !cur.RecoveringRotation || !cur.Time.Equal(now) || len(tracker.floors()) != 0), "completed source was not reopened at its failed export", cur)
	first.finish(true) // Duplicate completion must not clear another receipt.
	testkit.Require(t, !(len(tracker.inflight) != 0 || len(tracker.pending) != 0), "delivery receipts leaked")
}

func TestCheckpointNeverAcknowledgesQueuedOrFailedPayloads(t *testing.T) {
	now := time.Now().UTC()
	key := "source"
	c := &kubernetesLogCollector{deliveries: &logDeliveryTracker{}, cursors: map[string]kubernetesLogCursor{key: {Time: now, DrainedThrough: now, Visited: now, Boundary: map[[32]byte]int{sha256.Sum256([]byte("last")): 1}}}}
	pending := c.deliveries.begin(key, now.Add(-time.Minute))
	state, _ := c.checkpointState()
	position := state.Sources[logCheckpointKey(key)]
	testkit.Require(t, !(position.Time != pending.at.UnixNano() || position.Drained != 0 || len(position.Boundary) != 0), "admission was persisted as delivery", position)
	pending.finish(false)
	state, _ = c.checkpointState()
	testkit.Require(t, state.Sources[logCheckpointKey(key)].Time == pending.at.UnixNano(), "exhausted export retries lost the frontier")
	c.deliveries.takeFailure(key)
	state, _ = c.checkpointState()
	position = state.Sources[logCheckpointKey(key)]
	encoded, _ := json.Marshal(state)
	testkit.Require(t, !(position.Time != now.UnixNano() || len(position.Boundary) != 1 || strings.Contains(string(encoded), key) || strings.Contains(string(encoded), "last")), "acknowledged position or metadata isolation is wrong", position)
	for hash := range position.Boundary {
		if raw, err := base64.RawURLEncoding.DecodeString(hash); err != nil || len(raw) != 32 {
			t.Fatal("invalid witness")
		}
	}
}

func TestLogCheckpointPersistsDiscoveryBeforeOpeningAnySource(t *testing.T) {
	for _, unavailable := range []bool{false, true} {
		t.Run(fmt.Sprint(unavailable), func(t *testing.T) {
			api := &checkpointLeaseAPI{}
			store := checkpointStore(t, api)
			if _, ok, err := store.acquire(t.Context(), time.Now()); err != nil || !ok {
				t.Fatal(err)
			}
			if unavailable {
				api.err = errors.New("checkpoint storage unavailable")
			}
			var reads atomic.Int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/api/v1/pods" {
					w.Header().Set("Content-Type", "application/json")
					json.NewEncoder(w).Encode(corev1.PodList{Items: []corev1.Pod{runningLogPod("source")}})
					return
				}
				reads.Add(1)
				api.mu.Lock()
				state, err := decodeLogCheckpoint(api.lease.Annotations[logCheckpointAnnotation])
				api.mu.Unlock()
				testkit.Check(t, !(err != nil || len(state.Sources) != 1), "source was opened before its initial frontier was durable")
			}))
			defer server.Close()
			client := testkit.Must(kubernetes.NewForConfig(&rest.Config{Host: server.URL}))(t)
			c := newKubernetesLogCollectorWithClient(NewPipeline(Config{Enabled: true, QueueSize: 32}, nil), client)
			c.checkpoint, c.deliveries = store, &logDeliveryTracker{}
			c.collectOnce(t.Context())
			want := int64(1)
			if unavailable {
				want = 0
			}
			if reads.Load() != want {
				t.Fatal("storage failure did not stop source collection", reads.Load())
			}
		})
	}
}

func TestLogDeliveryAcknowledgesOnlyAfterAllExportersComplete(t *testing.T) {
	for _, fails := range []bool{false, true} {
		t.Run(fmt.Sprint(fails), func(t *testing.T) {
			p := NewPipeline(Config{Enabled: true, BatchSize: 1, RetryMaxAttempts: 1}, nil)
			entered, release := make(chan struct{}), make(chan struct{})
			p.exporter = MultiExporter{exporters: []Exporter{
				exportObservationTestExporter{name: "first", run: func(context.Context, []Event) error { return nil }},
				exportObservationTestExporter{name: "second", run: func(context.Context, []Event) error {
					close(entered)
					<-release
					if fails {
						return errors.New("export unavailable")
					}
					return nil
				}},
			}}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			mustNoErr(t, p.Start(ctx))
			tracker := &logDeliveryTracker{}
			at := time.Now().UTC()
			receipt := tracker.begin("source", at)
			testkit.Require(t, p.ingestLogLineWithDelivery(ctx, "source", "synthetic", nil, at, true, nil, receipt), "admission failed")
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("export did not start")
			}
			testkit.Check(t, tracker.floors()["source"].Equal(at), "partial exporter success acknowledged the record")
			close(release)
			deadline := time.Now().Add(5 * time.Second)
			for {
				tracker.mu.Lock()
				pending := len(tracker.pending)
				tracker.mu.Unlock()
				if pending == 0 {
					break
				}
				testkit.Require(t, !time.Now().After(deadline), "export did not finish its delivery receipt")
				time.Sleep(time.Millisecond)
			}
			_, pinned := tracker.floors()["source"]
			testkit.Check(t, pinned == fails, "export result did not preserve the correct replay frontier")
			mustNoErr(t, p.Stop(t.Context()))
		})
	}
}

func TestLogCheckpointEnforcesByteBoundAndRetainsUndiscoveredSources(t *testing.T) {
	now := time.Now().UTC()
	state := logCheckpointState{Version: 1, Sources: map[string]logCheckpointPosition{}}
	boundary := map[string]int{}
	for i := 0; i < 6000; i++ {
		hash := sha256.Sum256([]byte(fmt.Sprint(i)))
		boundary[base64.RawURLEncoding.EncodeToString(hash[:])] = 1
	}
	state.Sources[logCheckpointKey("source")] = logCheckpointPosition{Time: now.UnixNano(), Visited: now.Unix(), Boundary: boundary}
	raw, _ := json.Marshal(state)
	testkit.Require(t, len(raw) > logCheckpointLimit, "fixture did not exceed byte bound")
	testkit.WantErr(t, testkit.Err(decodeLogCheckpoint(string(raw))), "unbounded boundary accepted")
	fresh, expired := logCheckpointKey("fresh"), logCheckpointKey("expired")
	c := &kubernetesLogCollector{clock: func() time.Time { return now }, restored: map[string]logCheckpointPosition{fresh: {Time: now.Add(-20 * time.Minute).UnixNano(), Visited: now.Unix()}, expired: {Time: now.Add(-2 * time.Hour).UnixNano(), Visited: now.Add(-2 * time.Hour).Unix()}}}
	saved, err := c.checkpointState()
	testkit.Require(t, !(err != nil || len(saved.Sources) != 2 || saved.Sources[fresh].Time != c.restored[fresh].Time || saved.Sources[expired].Time != c.restored[expired].Time), "discovery failure discarded unread positions", saved, err)
}

func TestLogCheckpointCompactionNeverAdvancesUnreadFrontier(t *testing.T) {
	now := time.Now().UTC()
	for _, witnesses := range []int{0, 6000} {
		t.Run(fmt.Sprint(witnesses), func(t *testing.T) {
			state := logCheckpointState{Version: 1, Sources: map[string]logCheckpointPosition{}}
			original := map[string]logCheckpointPosition{}
			for i := range logCheckpointSources + 100 {
				position := logCheckpointPosition{Time: now.Add(-time.Duration(i+10) * time.Minute).UnixNano(), Visited: now.Add(-time.Duration(i) * time.Second).Unix()}
				if i == 0 && witnesses > 0 {
					position.Boundary = map[string]int{}
					for j := range witnesses {
						position.Boundary[logCheckpointKey(fmt.Sprint(j))] = 1
					}
				}
				key := logCheckpointKey(fmt.Sprint(i))
				state.Sources[key], original[key] = position, position
			}
			bounded := testkit.Must(compactLogCheckpoint(state))(t)
			raw, _ := json.Marshal(bounded)
			testkit.Require(t, !(len(raw) > logCheckpointLimit || len(bounded.Sources) > logCheckpointSources || bounded.ReplayFloor == 0), "checkpoint not bounded", len(raw), len(bounded.Sources))
			for key, before := range original {
				if after, ok := bounded.Sources[key]; ok {
					testkit.Require(t, reflect.DeepEqual(after, before), "retained frontier changed")
				} else if bounded.ReplayFloor > before.Time {
					t.Fatal("compaction advanced unread frontier")
				}
			}
			decoded := testkit.Must(decodeLogCheckpoint(string(raw)))(t)
			c := &kubernetesLogCollector{restored: decoded.Sources, replayFloor: decoded.ReplayFloor, replayFilter: decoded.ReplayFilter}
			for i := range logCheckpointSources + 100 {
				identity := fmt.Sprint(i)
				cur := c.restoreCursor(identity, now)
				testkit.Require(t, !(cur.Time.UnixNano() > original[logCheckpointKey(identity)].Time || !cur.RecoveringRotation), "restart reset compacted source", i, cur)
			}
		})
	}
}

func TestLogCheckpointCompleteRequiresAllExportAcknowledgements(t *testing.T) {
	now := time.Now().UTC()
	c := &kubernetesLogCollector{deliveries: &logDeliveryTracker{}, cursors: map[string]kubernetesLogCursor{"source": {Time: now, Visited: now, Complete: true}}}
	receipt := c.deliveries.begin("source", now)
	state, err := c.checkpointState()
	testkit.Require(t, !(err != nil || state.Sources[logCheckpointKey("source")].Complete), "queue admission marked source complete", state, err)
	receipt.finish(true)
	state, err = c.checkpointState()
	testkit.Require(t, !(err != nil || !state.Sources[logCheckpointKey("source")].Complete), "acknowledged EOF was not saved", state, err)
	c.restored = state.Sources
	if cur := c.restoreCursor("source", now); !cur.Complete {
		t.Fatal("completed source was reopened")
	}
}

func TestLogCheckpointPrunesCompleteSourcesBeforeAdmissionSave(t *testing.T) {
	now := time.Now().UTC()
	p := NewPipeline(Config{}, nil)
	api := &checkpointLeaseAPI{}
	store := checkpointStore(t, api)
	if _, ok, err := store.acquire(t.Context(), now); err != nil || !ok {
		t.Fatal(err)
	}
	c := &kubernetesLogCollector{pipeline: p, checkpoint: store, deliveries: &logDeliveryTracker{}, clock: func() time.Time { return now }, cursors: map[string]kubernetesLogCursor{"complete": {Time: now, Visited: now.Add(-2 * time.Hour), Complete: true}, "pending": {Time: now, Visited: now.Add(-2 * time.Hour), Complete: true}, "unread": {Time: now.Add(-3 * time.Hour), Visited: now.Add(-2 * time.Hour)}}, restored: map[string]logCheckpointPosition{logCheckpointKey("restored-complete"): {Time: now.UnixNano(), Visited: now.Add(-2 * time.Hour).Unix(), Complete: true}}}
	c.deliveries.begin("pending", now)
	c.pruneInactiveLogCursors()
	if _, ok := c.cursors["complete"]; ok || len(c.restored) != 0 || len(c.cursors) != 2 {
		t.Fatal("unsafe completed-source pruning", c.cursors, c.restored)
	}
	mustNoErr(t, c.saveCheckpoint(t.Context(), false))
	state, err := decodeLogCheckpoint(api.lease.Annotations[logCheckpointAnnotation])
	testkit.Require(t, !(err != nil || len(state.Sources) != 2 || c.pipeline.sourceCheckpoint.Sources != 2), "admission save lost pending/unread frontier", state, err)
	testkit.Require(t, c.pipeline.sourceCheckpoint.SerializedBytes == len(api.lease.Annotations[logCheckpointAnnotation]), "checkpoint bytes describe the cache rather than durable state")
	testkit.Require(t, !(c.cursors["pending"].Time.IsZero() || c.restored[logCheckpointKey("unread")].Time == 0), "pending identity lost or inactive frontier not retained")
}

func BenchmarkLogCheckpointCompaction(b *testing.B) {
	now := time.Now().UTC()
	for b.Loop() {
		state := logCheckpointState{Version: 1, Sources: map[string]logCheckpointPosition{}}
		for i := range 3000 {
			state.Sources[logCheckpointKey(fmt.Sprint(i))] = logCheckpointPosition{Time: now.Add(-time.Duration(i) * time.Second).UnixNano(), Visited: now.Unix()}
		}
		testkit.NoErr(b, testkit.Err(compactLogCheckpoint(state)))
	}
}

func TestLogCheckpointUnprovenReplaySurvivesBudgetsAndAnotherRestart(t *testing.T) {
	c, target, rotated, _ := rotationFixture(t, 1, "A stdout F before\nB stdout F retained\n", "C stdout F after\n")
	c.replayFloor = time.Now().UTC().Add(-20 * time.Minute).UnixNano()
	c.replayFilter = make([]byte, logCheckpointFilterBytes)
	logCheckpointMembership(c.replayFilter, logCheckpointKey(logTargetKey(target)), true)
	rotated.Store(true)
	for range 2 {
		rotationPoll(t, c, target)
	}
	key := logTargetKey(target)
	if cur := c.cursors[key]; !cur.RecoveringRotation || !cur.RecoveryUnproven {
		t.Fatal("budget stop erased uncertainty", cur)
	}
	state, err := c.checkpointState()
	testkit.Require(t, !(err != nil || !state.Sources[logCheckpointKey(key)].Unproven), "checkpoint erased replay uncertainty", state, err)
	replacement := newKubernetesLogCollectorWithClient(NewPipeline(c.pipeline.cfg, nil), c.client)
	replacement.restored, replacement.replayFloor, replacement.replayFilter = state.Sources, state.ReplayFloor, state.ReplayFilter
	for range 5 {
		rotationPoll(t, replacement, target)
	}
	testkit.Require(t, replacement.pipeline.sourceCheckpoint.UnprovenReplays == 1, "budgeted restart claimed proven recovery", replacement.pipeline.sourceCheckpoint)
	if got := rotationMessages(t, replacement.pipeline); !reflect.DeepEqual(got, []string{"retained", "after"}) {
		t.Fatal("inclusive restart frontier changed", got)
	}
}

func TestLogCheckpointRetentionResetDoesNotKeepObsoleteWitness(t *testing.T) {
	c, target, rotated, _ := rotationFixture(t, 10, "A stdout F before\nB stdout F retained\n", "C stdout F after\n")
	rotationPoll(t, c, target)
	state := testkit.Must(c.checkpointState())(t)
	replacement := newKubernetesLogCollectorWithClient(NewPipeline(c.pipeline.cfg, nil), c.client)
	replacement.pipeline.cfg.Retention = 5 * time.Minute
	replacement.restored = state.Sources
	replacement.clock = func() time.Time { return time.Now().UTC().Add(20 * time.Minute) }
	rotated.Store(true)
	rotationPoll(t, replacement, target)
	testkit.Require(t, !(replacement.pipeline.kubernetesLogCursorGaps.Load() != 1 || replacement.pipeline.sourceGapReceipts[0].Reason != "retention_window"), "obsolete witness fabricated a second rotation gap", replacement.pipeline.sourceGapReceipts)
	testkit.Require(t, replacement.pipeline.sourceCheckpoint.UnprovenReplays == 1, "retention reset claimed proven checkpoint replay")
}

func TestLogCheckpointCompactedMembershipHasNoFalseNegatives(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	c := &kubernetesLogCollector{replayFloor: now.Add(-48 * time.Hour).UnixNano(), replayFilter: make([]byte, logCheckpointFilterBytes)}
	for i := range 10000 {
		logCheckpointMembership(c.replayFilter, logCheckpointKey(fmt.Sprint(i)), true)
	}
	for i := range 10000 {
		cur := c.restoreCursor(fmt.Sprint(i), now)
		testkit.Require(t, !(cur.Time.UnixNano() != c.replayFloor || !cur.RecoveringRotation), "compacted identity lost its recovery floor", i)
	}
	// Negative membership permits the ordinary first-discovery lookback. A
	// false positive only causes conservative replay, never a skipped frontier.
	fresh := &kubernetesLogCollector{replayFloor: c.replayFloor, replayFilter: make([]byte, logCheckpointFilterBytes)}
	if cur := fresh.restoreCursor("new-source", now); !cur.Time.Equal(now.Add(-5*time.Minute)) || cur.RecoveringRotation {
		t.Fatal("negative identity inherited compacted history", cur)
	}
	key := logCheckpointKey("0")
	c.restored = map[string]logCheckpointPosition{key: {Time: now.Add(-20 * time.Minute).UnixNano(), Visited: now.Unix()}}
	if cur := c.restoreCursor("0", now); !cur.Time.Equal(now.Add(-20*time.Minute)) || !cur.RecoveringRotation {
		t.Fatal("exact source position lost precedence", cur)
	}
}

func TestLogCheckpointCompactionPreservesMembershipAcrossChurnAndSaturation(t *testing.T) {
	now := time.Now().UTC()
	state := logCheckpointState{Version: 1, Sources: map[string]logCheckpointPosition{}}
	original := map[string]int64{}
	for round := range 4 {
		for i := range 3000 {
			identity := fmt.Sprintf("source-%d-%d", round, i)
			key := logCheckpointKey(identity)
			at := now.Add(-time.Duration(round*3000+i+1) * time.Second).UnixNano()
			state.Sources[key] = logCheckpointPosition{Time: at, Visited: now.Unix()}
			original[identity] = at
		}
		var err error
		state, err = compactLogCheckpoint(state)
		mustNoErr(t, err)
		raw, _ := json.Marshal(state)
		state, err = decodeLogCheckpoint(string(raw))
		testkit.Require(t, !(err != nil || len(raw) > logCheckpointLimit), "churn exceeded durable bound", len(raw), err)
		// Each restart gets an independent exact-position map.
		restored := make(map[string]logCheckpointPosition, len(state.Sources))
		for key, position := range state.Sources {
			restored[key] = position
		}
		c := &kubernetesLogCollector{restored: restored, replayFloor: state.ReplayFloor, replayFilter: state.ReplayFilter}
		for identity, at := range original {
			cur := c.restoreCursor(identity, now)
			testkit.Require(t, !(cur.Time.UnixNano() > at || !cur.RecoveringRotation), "churn silently advanced a frontier", identity)
		}
	}
	for i := range state.ReplayFilter {
		state.ReplayFilter[i] = 255
	}
	c := &kubernetesLogCollector{replayFloor: state.ReplayFloor, replayFilter: state.ReplayFilter}
	cur := c.restoreCursor("previously-unseen-source", now)
	testkit.Require(t, !(cur.Time.UnixNano() != state.ReplayFloor || !cur.RecoveryUnproven), "saturated membership claimed proven recovery", cur)
	for _, filter := range [][]byte{nil, make([]byte, 1)} {
		state.ReplayFilter = filter
		raw, _ := json.Marshal(state)
		testkit.WantErr(t, testkit.Err(decodeLogCheckpoint(string(raw))), "compacted floor accepted without fixed membership")
	}
}

func TestLogCheckpointCompactsAcknowledgedCompleteSourcesWithoutReplayFloor(t *testing.T) {
	now := time.Now().UTC()
	state := logCheckpointState{Version: 1, Sources: map[string]logCheckpointPosition{}}
	for i := range 3000 {
		state.Sources[logCheckpointKey(fmt.Sprint(i))] = logCheckpointPosition{Time: now.UnixNano(), Visited: now.Unix(), Complete: true}
	}
	state, err := compactLogCheckpoint(state)
	testkit.Require(t, !(err != nil || len(state.Sources) > logCheckpointSources || state.ReplayFloor != 0 || len(state.ReplayFilter) != 0), "completed-only churn created unread replay state", err)
}

func TestLogCheckpointConfigurationRequiresPairAndDelivery(t *testing.T) {
	for _, cfg := range []Config{{LogCheckpointName: "positions"}, {LogCheckpointNamespace: "system"}, {KubernetesLogsEnabled: true, LogCheckpointNamespace: "system", LogCheckpointName: "positions"}} {
		testkit.Require(t, cfg.Validate() != nil, "invalid durable collection config accepted")
	}
	mustNoErr(t, (Config{KubernetesLogsEnabled: true, LogCheckpointNamespace: "system", LogCheckpointName: "positions", LokiURL: "http://logs.example.test"}).Validate())
}

func TestLogCheckpointRollingSuccessorWaitsAndReleasesPinnedFrontier(t *testing.T) {
	api := &checkpointLeaseAPI{}
	owner := checkpointStore(t, api)
	now := time.Now().UTC()
	state, ok, err := owner.acquire(t.Context(), now)
	testkit.Require(t, !(err != nil || !ok), ok, err)
	var discoveries atomic.Int64
	c, p := coverageCollector(t, Config{Enabled: true, KubernetesLogPollInterval: 200 * time.Millisecond, QueueSize: 32}, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/pods" {
			discoveries.Add(1)
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(corev1.PodList{Items: []corev1.Pod{runningLogPod("source")}})
			return
		}
		fmt.Fprintf(w, "%s synthetic\n", now.Format(time.RFC3339Nano))
	})
	c.checkpoint, c.deliveries = checkpointStore(t, api), &logDeliveryTracker{}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	p.ctx = ctx
	done := make(chan struct{})
	go func() { c.run(); close(done) }()
	wait := func(match func() bool) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for !match() {
			testkit.Require(t, !time.Now().After(deadline), "collector condition did not converge")
			time.Sleep(time.Millisecond)
		}
	}
	wait(func() bool {
		p.sourceObservationMu.Lock()
		defer p.sourceObservationMu.Unlock()
		return p.sourceCheckpoint.State == "standby"
	})
	testkit.Require(t, discoveries.Load() == 0, "standby collector performed source I/O")
	mustNoErr(t, owner.save(t.Context(), state, now, true))
	wait(func() bool { return p.received.Load() > 0 })
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("collector did not release on shutdown")
	}
	api.mu.Lock()
	defer api.mu.Unlock()
	testkit.Require(t, !(api.lease.Spec.HolderIdentity == nil || *api.lease.Spec.HolderIdentity != ""), "graceful shutdown did not release ownership")
	saved, err := decodeLogCheckpoint(api.lease.Annotations[logCheckpointAnnotation])
	key := logCheckpointKey(logTargetKey(kubernetesLogTarget{pod: runningLogPod("source"), container: "app"}))
	testkit.Require(t, !(err != nil || saved.Sources[key].Time > now.UnixNano() || saved.Sources[key].Complete), "queued payload was lost on handover", saved, err)
}

func TestCheckpointReplayRequiresConfirmedDelivery(t *testing.T) {
	// The first line has another identical occurrence and a different
	// neighbor at the same timestamp. Neither may be skipped.
	for _, state := range []string{"confirmed", "pending", "failed", "legacy"} {
		t.Run(state, func(t *testing.T) {
			c, target, rotated, _ := rotationFixture(t, 1, "A stdout F before\nA stdout F before\nA stdout F neighbor\n", "C stdout F after\n")
			if state != "legacy" {
				c.deliveries = &logDeliveryTracker{}
			}
			rotationPoll(t, c, target)
			if len(c.pipeline.queue) != 1 {
				t.Fatal("expected one admitted record before restart")
			}
			first := <-c.pipeline.queue
			switch state {
			case "confirmed":
				first.delivery.finish(true)
			case "failed":
				first.delivery.finish(false)
			}
			saved := testkit.Must(c.checkpointState())(t)
			raw := testkit.Must(json.Marshal(saved))(t)
			recovered := testkit.Must(decodeLogCheckpoint(string(raw)))(t)
			rotated.Store(true)
			replacement := newKubernetesLogCollectorWithClient(NewPipeline(c.pipeline.cfg, nil), c.client)
			replacement.deliveries = &logDeliveryTracker{}
			replacement.restored = recovered.Sources
			for range 5 {
				rotationPoll(t, replacement, target)
			}
			want := []string{"before", "before", "neighbor", "after"}
			if state == "confirmed" {
				want = want[1:]
			}
			if got := rotationMessages(t, replacement.pipeline); !reflect.DeepEqual(got, want) {
				t.Fatalf("replayed %v after %s delivery, want %v", got, state, want)
			}
			if replacement.pipeline.kubernetesLogCursorGaps.Load() != 0 {
				t.Fatal("retained source with equal timestamps reported a gap")
			}
		})
	}
}

func TestCheckpointDiscoveryCannotUpgradeAnUnconfirmedWitness(t *testing.T) {
	key := logCheckpointKey("source")
	now := time.Now().UTC()
	hash := logCheckpointKey("message")
	for _, confirmed := range []bool{false, true} {
		position := logCheckpointPosition{
			Time: now.UnixNano(), Visited: now.Unix(), Delivered: confirmed,
			Boundary: map[string]int{hash: 2},
		}
		c := &kubernetesLogCollector{
			deliveries: &logDeliveryTracker{},
			restored:   map[string]logCheckpointPosition{key: position},
		}
		cur := c.restoreCursor("source", now)
		cur.Visited = now // Discovery marks each source visited before its pre-read save.
		c.cursors = map[string]kubernetesLogCursor{"source": cur}
		snapshot := testkit.Must(c.checkpointState())(t)
		if got := snapshot.Sources[key]; !reflect.DeepEqual(got, position) {
			t.Fatalf("discovery changed saved position before collection: got %+v, want %+v", got, position)
		}
		// A new occurrence of an identical message at the same instant
		// extends the live count without changing the retention witness.
		digest := sha256.Sum256([]byte("message"))
		cur.Boundary[digest]++
		if cur.RecoveryBoundary[digest] != 2 {
			t.Fatal("a live occurrence extended the restored retention witness")
		}
		receipt := c.deliveries.begin("source", now)
		snapshot = testkit.Must(c.checkpointState())(t)
		if snapshot.Sources[key].Delivered {
			t.Fatal("in-flight occurrence at the frontier was acknowledged")
		}
		receipt.finish(true)
		snapshot = testkit.Must(c.checkpointState())(t)
		got := snapshot.Sources[key]
		if confirmed {
			if !got.Delivered || got.Boundary[hash] != 3 {
				t.Fatal("acknowledged new occurrence was lost at a second checkpoint", got)
			}
		} else if got.Delivered || got.Boundary[hash] != 2 {
			t.Fatal("partial recovery acknowledged an unseen occurrence", got)
		}
	}
}

func TestCheckpointDeliveredBoundaryStillDetectsRetentionLoss(t *testing.T) {
	c, target, rotated, _ := rotationFixture(t, 10, "B stdout F retained\n", "C stdout F after\n")
	c.deliveries = &logDeliveryTracker{}
	rotationPoll(t, c, target)
	if len(c.pipeline.queue) != 1 {
		t.Fatal("missing initial delivery")
	}
	(<-c.pipeline.queue).delivery.finish(true)
	snapshot := testkit.Must(c.checkpointState())(t)
	if !snapshot.Sources[logCheckpointKey(logTargetKey(target))].Delivered {
		t.Fatal("confirmed boundary was not saved")
	}
	rotated.Store(true)
	replacement := newKubernetesLogCollectorWithClient(NewPipeline(c.pipeline.cfg, nil), c.client)
	replacement.deliveries = &logDeliveryTracker{}
	replacement.restored = snapshot.Sources
	rotationPoll(t, replacement, target)
	if replacement.pipeline.kubernetesLogCursorGaps.Load() != 1 {
		t.Fatal("missing acknowledged boundary no longer signals a retention gap")
	}
	if got := rotationMessages(t, replacement.pipeline); !reflect.DeepEqual(got, []string{"retained", "after"}) {
		t.Fatal("retained data after the lost boundary was skipped", got)
	}
}

func TestCheckpointRejectsInconsistentDeliveryMarker(t *testing.T) {
	for _, position := range []logCheckpointPosition{
		{Time: 4, Visited: 1, Delivered: true},
		{Time: 4, Visited: 1, Delivered: true, Unproven: true, Boundary: map[string]int{logCheckpointKey("retained"): 1}},
	} {
		raw := testkit.Must(json.Marshal(logCheckpointState{Version: 1, Sources: map[string]logCheckpointPosition{logCheckpointKey("source"): position}}))(t)
		if _, err := decodeLogCheckpoint(string(raw)); err == nil {
			t.Fatal("accepted an acknowledgement without a proven boundary", position)
		}
	}
}
