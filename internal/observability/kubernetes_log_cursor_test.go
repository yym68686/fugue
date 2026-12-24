package observability

import (
	"context"
	"encoding/json"
	"fmt"
	"fugue/internal/testkit"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestCatchupUsesOnlyUnusedCycleBudgetAfterEverySourceGetsATurn(t *testing.T) {
	ts := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	var quietReads atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/pods" {
			pods := []corev1.Pod{}
			for _, name := range []string{"busy", "quiet"} {
				pods = append(pods, runningLogPod(name))
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(corev1.PodList{Items: pods})
			return
		}
		if strings.Contains(r.URL.Path, "/quiet/") {
			quietReads.Add(1)
			fmt.Fprintf(w, "%s quiet\n", ts.Format(time.RFC3339Nano))
			return
		}
		for i := 0; i < 6; i++ {
			fmt.Fprintf(w, "%s line-%d\n", ts.Add(time.Duration(i)*time.Second).Format(time.RFC3339Nano), i)
		}
	}))
	defer server.Close()
	client, _ := kubernetes.NewForConfig(&rest.Config{Host: server.URL})
	p := NewPipeline(Config{Enabled: true, QueueSize: 32, BatchSize: 2, KubernetesLogMaxLinesPerCycle: 6, KubernetesLogTailLines: 2, KubernetesLogPollInterval: time.Second}, nil)
	c := newKubernetesLogCollectorWithClient(p, client)
	c.collectOnce(t.Context())
	testkit.Requiref(t, !(p.kubernetesLogLines.Load() != 6 || quietReads.Load() != 1 || p.dropped.Load() != 0 || p.kubernetesLogDeferredTargets.Load() != 0), "catchup broke budgets/fairness: lines=%d quiet=%d dropped=%d deferred=%d", p.kubernetesLogLines.Load(), quietReads.Load(), p.dropped.Load(), p.kubernetesLogDeferredTargets.Load())
	if got := p.sourceObservationCycle; got.CatchupReads != 2 || got.RemainingBudget != 0 || got.Visited != 2 {
		t.Fatalf("incorrect cycle evidence: %+v", got)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var remaining atomic.Int64
	remaining.Store(10)
	testkit.Require(t, !(c.catchupCursorTargets(ctx, nil, &remaining) != 0 || remaining.Load() != 10), "catchup ignored cancellation")
}

func TestCatchupReservesItsReadBudgetForReachableSources(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	pods := []corev1.Pod{}
	for i := 0; i < 12; i++ {
		pod := runningLogPod(fmt.Sprintf("blocked-%02d", i))
		pod.Spec.NodeName = "offline"
		pods = append(pods, pod)
	}
	for _, name := range []string{"writer-a", "writer-b"} {
		pods = append(pods, runningLogPod(name))
	}

	origin := now
	var blocked, healthy atomic.Int64
	cfg := Config{Enabled: true, QueueSize: 64, BatchSize: 2, KubernetesLogMaxLinesPerCycle: 40,
		KubernetesLogTailLines: 2, KubernetesLogPollInterval: time.Second}
	c, p := coverageCollector(t, cfg, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/pods" {
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(corev1.PodList{Items: pods})
			return
		}
		if strings.Contains(r.URL.Path, "/blocked-") {
			blocked.Add(1)
			return
		}
		healthy.Add(1)
		// An inclusive read repeats the boundary. Both writers need four
		// catch-up reads to finish nine lines without dropping a timestamp.
		for i := 0; i < 9; i++ {
			at := origin.Add(time.Duration(i/3-10) * time.Second)
			fmt.Fprintf(w, "%s record-%d\n", at.Format(time.RFC3339Nano), i)
		}
	})
	c.clock = func() time.Time { return now }
	c.nodeRetries = map[string]kubernetesLogNodeRetry{
		"offline": {Failures: 1, NextAttempt: now.Add(time.Minute), Visited: now},
	}
	c.collectOnce(t.Context())
	cycle := p.sourceObservationCycle
	if blocked.Load() != 0 || healthy.Load() != 10 || p.kubernetesLogLines.Load() != 18 {
		t.Fatalf("offline=%d healthy=%d lines=%d cycle=%+v", blocked.Load(), healthy.Load(), p.kubernetesLogLines.Load(), cycle)
	}
	if cycle.CatchupReads != 8 || cycle.Visited != int64(len(pods)) || cycle.RemainingBudget != cycle.InitialBudget-18 {
		t.Fatalf("incorrect read or line accounting: %+v", cycle)
	}
	if p.kubernetesLogBackoffTargets.Load() != 12 || p.dropped.Load() != 0 {
		t.Fatal("blocked source coverage or queue admission changed")
	}
	for key, cur := range c.cursors {
		if strings.Contains(key, "/blocked-") {
			if cur.PendingAt.IsZero() || !cur.LastRead.IsZero() {
				t.Fatalf("blocked source was lost or credited with a read: %s", key)
			}
		} else if !cur.PendingAt.IsZero() || !cur.DrainedThrough.Equal(now) {
			t.Fatalf("reachable source did not drain: %s", key)
		}
	}

	now = now.Add(time.Minute)
	c.collectOnce(t.Context())
	if blocked.Load() == 0 || p.kubernetesLogLines.Load() != 18 {
		t.Fatalf("half-open node was starved or a boundary replayed: reads=%d lines=%d", blocked.Load(), p.kubernetesLogLines.Load())
	}
}

func TestCollectionResumesAtFirstUnscheduledSourceAndReturnsUnusedBudget(t *testing.T) {
	var p *Pipeline
	ts := time.Now().UTC().Add(-time.Minute).Format(time.RFC3339Nano)
	opened := make(chan struct{}, 3)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/pods" {
			pods := []corev1.Pod{}
			for _, name := range []string{"a", "b", "c"} {
				pods = append(pods, runningLogPod(name))
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(corev1.PodList{Items: pods})
			return
		}
		opened <- struct{}{}
		if strings.Contains(r.URL.Path, "/pods/a/") {
			return
		}
		fmt.Fprintf(w, "%s one\n", ts)
	}))
	defer server.Close()
	client, _ := kubernetes.NewForConfig(&rest.Config{Host: server.URL})
	p = NewPipeline(Config{Enabled: true, QueueSize: 32, KubernetesLogMaxLinesPerCycle: 1, KubernetesLogPollInterval: 5 * time.Second}, nil)
	c := newKubernetesLogCollectorWithClient(p, client)
	c.collectOnce(t.Context())
	testkit.Requiref(t, !(len(opened) != 2 || p.kubernetesLogLines.Load() != 1 || c.targetOffset != 2), "in-flight blocked source did not get next turn: requests=%d lines=%d offset=%d", len(opened), p.kubernetesLogLines.Load(), c.targetOffset)
}

func TestCollectionReservesBudgetForSlowerInFlightSource(t *testing.T) {
	var p *Pipeline
	ts := time.Now().UTC().Add(-time.Minute).Format(time.RFC3339Nano)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/pods" {
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(corev1.PodList{Items: []corev1.Pod{runningLogPod("slow"), runningLogPod("fast")}})
			return
		}
		if strings.Contains(r.URL.Path, "/slow/") {
			deadline := time.Now().Add(time.Second)
			for p.kubernetesLogLines.Load() < 2 && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
		}
		for i := 0; i < 10; i++ {
			fmt.Fprintf(w, "%s line-%d\n", ts, i)
		}
	}))
	defer server.Close()
	client, _ := kubernetes.NewForConfig(&rest.Config{Host: server.URL})
	p = NewPipeline(Config{Enabled: true, QueueSize: 32, KubernetesLogMaxLinesPerCycle: 4, KubernetesLogTailLines: 10}, nil)
	c := newKubernetesLogCollectorWithClient(p, client)
	c.collectOnce(t.Context())
	v, _ := p.DiagnosticSources(t.Context())
	rows := v.(map[string]any)["sources"].([]logSourceObservation)
	testkit.Requiref(t, !(len(rows) != 2 || rows[0].Lines != 2 || rows[1].Lines != 2 || p.kubernetesLogLines.Load() != 4 || p.dropped.Load() != 0), "fast source consumed slower source budget: %+v", rows)
}

func TestCursorReadsFrontOfBacklogAndEqualTimestampOccurrences(t *testing.T) {
	ts := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	line := ts.Format(time.RFC3339Nano) + " repeated\n"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Check(t, !(r.URL.Query().Has("tailLines") || !r.URL.Query().Has("sinceTime")), "expected inclusive cursor, not newest tail", r.URL)
		fmt.Fprint(w, strings.Repeat(line, 5))
	}))
	defer server.Close()
	client := testkit.Must(kubernetes.NewForConfig(&rest.Config{Host: server.URL}))(t)
	p := NewPipeline(Config{Enabled: true, QueueSize: 32, MemoryLimitBytes: 1 << 20, KubernetesLogTailLines: 2, KubernetesLogMaxLinesPerCycle: 2, KubernetesLogPollInterval: time.Second}, nil)
	c := newKubernetesLogCollectorWithClient(p, client)
	target := kubernetesLogTarget{pod: corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "pod"}}, container: "app"}
	for i := 0; i < 4; i++ {
		var b atomic.Int64
		b.Store(2)
		c.collectCursorTarget(t.Context(), target, &b)
	}
	testkit.Equal(t, p.Snapshot().KubernetesLogLines, 5, "lost or duplicated equal-time lines")
}
func TestCursorDoesNotAdvanceOverQueueRejection(t *testing.T) {
	ts := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, "%s one\n%s two\n", ts.Format(time.RFC3339Nano), ts.Add(time.Second).Format(time.RFC3339Nano))
	}))
	defer server.Close()
	client, _ := kubernetes.NewForConfig(&rest.Config{Host: server.URL})
	p := NewPipeline(Config{Enabled: true, QueueSize: 1, MemoryLimitBytes: 1 << 20, KubernetesLogTailLines: 10, KubernetesLogPollInterval: time.Second}, nil)
	c := newKubernetesLogCollectorWithClient(p, client)
	target := kubernetesLogTarget{pod: corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "pod"}}, container: "app"}
	var budget atomic.Int64
	budget.Store(10)
	c.collectCursorTarget(t.Context(), target, &budget)
	testkit.Require(t, c.cursors[logTargetKey(target)].Time.Equal(ts), "cursor skipped rejected record")
}

func TestCursorOpenFailurePreservesStartAndRecoveryEvidence(t *testing.T) {
	var unavailable atomic.Bool
	unavailable.Store(true)
	var requestedSince []string
	ts := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestedSince = append(requestedSince, r.URL.Query().Get("sinceTime"))
		if unavailable.Load() {
			http.Error(w, "source unavailable", http.StatusBadGateway)
			return
		}
		fmt.Fprintf(w, "%s recovered\n", ts.Format(time.RFC3339Nano))
	}))
	defer server.Close()
	client := testkit.Must(kubernetes.NewForConfig(&rest.Config{Host: server.URL}))(t)
	p := NewPipeline(Config{Enabled: true, QueueSize: 32, KubernetesLogPollInterval: time.Second}, nil)
	c := newKubernetesLogCollectorWithClient(p, client)
	target := kubernetesLogTarget{pod: corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "sample", Name: "pod"}}, container: "app"}
	key := logTargetKey(target)
	var budget atomic.Int64
	budget.Store(10)
	c.collectCursorTarget(t.Context(), target, &budget)
	cur, exists := c.cursors[key]
	testkit.Requiref(t, !(!exists || cur.Time.IsZero() || !cur.PendingAt.Equal(cur.Time) || cur.NextAttempt.IsZero() || budget.Load() != 10), "failed first read lost its coverage boundary: exists=%v cursor=%+v budget=%d", exists, cur, budget.Load())
	testkit.Require(t, c.catchupCursorTargets(t.Context(), []kubernetesLogTarget{target}, &budget) == 0, "failed source consumed catch-up requests")
	cur.NextAttempt = time.Time{}
	c.cursors[key] = cur
	unavailable.Store(false)
	c.collectCursorTarget(t.Context(), target, &budget)
	testkit.Requiref(t, !(len(requestedSince) != 2 || requestedSince[0] != requestedSince[1] || !c.cursors[key].PendingAt.IsZero() || p.kubernetesLogLines.Load() != 1 || p.kubernetesLogErrors.Load() != 1), "recovery skipped/replayed data or hid failure: since=%v cursor=%+v lines=%d errors=%d", requestedSince, c.cursors[key], p.kubernetesLogLines.Load(), p.kubernetesLogErrors.Load())
}

func TestCursorOpenFailurePreservesExistingProgressAndPendingBoundary(t *testing.T) {
	for _, code := range []int{http.StatusBadGateway, http.StatusNotFound} {
		for _, pending := range []bool{false, true} {
			t.Run(fmt.Sprintf("status-%d-pending-%t", code, pending), func(t *testing.T) {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if code == http.StatusNotFound {
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(code)
						json.NewEncoder(w).Encode(metav1.Status{TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"}, Status: "Failure", Code: 404, Reason: metav1.StatusReasonNotFound, Message: `pods "pod" not found`})
						return
					}
					http.Error(w, http.StatusText(code), code)
				}))
				defer server.Close()
				client := testkit.Must(kubernetes.NewForConfig(&rest.Config{Host: server.URL}))(t)
				p := NewPipeline(Config{Enabled: true}, nil)
				c := newKubernetesLogCollectorWithClient(p, client)
				target := kubernetesLogTarget{pod: corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "sample", Name: "pod"}}, container: "app"}
				key := logTargetKey(target)
				start := time.Now().UTC().Add(-time.Hour)
				cur := kubernetesLogCursor{Time: start, DrainedThrough: start.Add(59 * time.Minute)}
				if pending {
					cur.PendingAt = start.Add(58 * time.Minute)
				}
				c.cursors = map[string]kubernetesLogCursor{key: cur}
				var budget atomic.Int64
				budget.Store(10)
				c.collectCursorTarget(t.Context(), target, &budget)
				got := c.cursors[key]
				wantPending := cur.PendingAt
				if !pending && code == http.StatusBadGateway {
					wantPending = cur.DrainedThrough
				}
				testkit.Requiref(t, !(!got.Time.Equal(cur.Time) || !got.DrainedThrough.Equal(cur.DrainedThrough) || !got.PendingAt.Equal(wantPending) || budget.Load() != 10), "failure changed read boundary: before=%+v after=%+v", cur, got)
			})
		}
	}
}

func TestCursorDoesNotRepollFinishedContainersOrCountOldUnavailableLogs(t *testing.T) {
	var calls atomic.Int32
	ts := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		fmt.Fprintf(w, "%s final message\n", ts.Format(time.RFC3339Nano))
	}))
	defer server.Close()
	client, _ := kubernetes.NewForConfig(&rest.Config{Host: server.URL})
	p := NewPipeline(Config{Enabled: true, QueueSize: 32}, nil)
	c := newKubernetesLogCollectorWithClient(p, client)
	target := kubernetesLogTarget{pod: corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "pod"}, Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "app", ContainerID: "instance", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{FinishedAt: metav1.NewTime(ts)}}}}}}, container: "app"}
	var budget atomic.Int64
	budget.Store(20)
	c.collectCursorTarget(t.Context(), target, &budget)
	c.collectCursorTarget(t.Context(), target, &budget)
	testkit.Require(t, !(calls.Load() != 1 || p.Snapshot().KubernetesLogLines != 1), "drained terminated container was reread")
	target.pod.Status.ContainerStatuses[0].ContainerID = "old-instance"
	target.pod.Status.ContainerStatuses[0].State.Terminated.FinishedAt = metav1.NewTime(ts.Add(-time.Hour))
	c.collectCursorTarget(t.Context(), target, &budget)
	testkit.Require(t, calls.Load() == 1, "queried terminated instance outside bootstrap window")
}

func TestCursorUnavailableLogBodyIsCountedOnceAndBacksOff(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		fmt.Fprint(w, "unable to retrieve container logs for containerd://expired")
	}))
	defer server.Close()
	client, _ := kubernetes.NewForConfig(&rest.Config{Host: server.URL})
	p := NewPipeline(Config{Enabled: true}, nil)
	c := newKubernetesLogCollectorWithClient(p, client)
	target := kubernetesLogTarget{pod: corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "pod"}}, container: "app"}
	var budget atomic.Int64
	budget.Store(20)
	c.collectCursorTarget(t.Context(), target, &budget)
	c.collectCursorTarget(t.Context(), target, &budget)
	testkit.Require(t, !(calls.Load() != 1 || p.kubernetesLogCursorGaps.Load() != 1 || p.kubernetesLogLines.Load() != 0), "unavailable body replayed or ingested")
}

func TestCollectionBackpressureDefersReadsUntilQueueDrains(t *testing.T) {
	var logReads atomic.Int32
	ts := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/pods" {
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(corev1.PodList{Items: []corev1.Pod{runningLogPod("pod")}})
			return
		}
		logReads.Add(1)
		for i := 0; i < 4; i++ {
			fmt.Fprintf(w, "%s pending-%d\n", ts.Add(time.Duration(i)*time.Second).Format(time.RFC3339Nano), i)
		}
	}))
	defer server.Close()
	client, _ := kubernetes.NewForConfig(&rest.Config{Host: server.URL})
	p := NewPipeline(Config{Enabled: true, QueueSize: 8, BatchSize: 2}, nil)
	for i := 0; i < 7; i++ {
		testkit.Require(t, p.IngestLogLine(t.Context(), "test", "queued"), "fixture queue admission failed")
	}
	c := newKubernetesLogCollectorWithClient(p, client)
	c.collectOnce(t.Context())
	testkit.Require(t, !(logReads.Load() != 0 || p.dropped.Load() != 0), "full queue caused speculative reads/drops")
	for len(p.queue) > 0 {
		q := <-p.queue
		p.ordinaryQueuedSlots.Add(-1)
		p.queueDepth.Add(-1)
		p.queuedBytes.Add(-int64(len(q.payload)))
	}
	c.collectOnce(t.Context())
	testkit.Require(t, !(logReads.Load() != 1 || p.kubernetesLogLines.Load() != 4 || p.dropped.Load() != 0), "deferred source did not resume without loss")
}

func TestMovingRetentionFloorReportsOneContinuousGapUntilRecovery(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	first := now.Add(-2 * time.Hour)
	var reachable atomic.Bool
	var availableAt atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !reachable.Load() {
			http.Error(w, "temporarily unavailable", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintf(w, "%s recovered\n", time.Unix(availableAt.Load(), 0).UTC().Format(time.RFC3339Nano))
	}))
	defer server.Close()
	client := testkit.Must(kubernetes.NewForConfig(&rest.Config{Host: server.URL, QPS: 100, Burst: 100}))(t)
	p := NewPipeline(Config{Enabled: true, Retention: time.Hour}, nil)
	c := newKubernetesLogCollectorWithClient(p, client)
	c.clock = func() time.Time { return now }
	target := kubernetesLogTarget{pod: corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "test", Name: "app"}, Spec: corev1.PodSpec{NodeName: "node"}}, container: "main"}
	key := logTargetKey(target)
	c.cursors = map[string]kubernetesLogCursor{key: {Time: first}}
	poll := func() {
		t.Helper()
		var budget atomic.Int64
		budget.Store(10)
		c.collectCursorTarget(t.Context(), target, &budget)
	}
	for i := 0; i < 4; i++ {
		poll()
		now = now.Add(5 * time.Minute)
	}
	row := p.sourceObservations[key]
	testkit.Requiref(t, !(p.kubernetesLogCursorGaps.Load() != 1 || row.GapEvents != 1 || row.GapReason != "retention_window" || !row.GapLowerBound.Equal(first) || !row.GapUpperBound.Equal(now.Add(-65*time.Minute))), "continuous outage lost its interval or counted again: %+v", row)
	testkit.Require(t, p.kubernetesLogLines.Load() == 0, "an unavailable source produced log records")
	now = now.Add(5 * time.Minute)
	availableAt.Store(now.Add(-time.Second).Unix())
	reachable.Store(true)
	poll()
	if cur := c.cursors[key]; !cur.DrainedThrough.Equal(now) || !cur.RetentionGapThrough.IsZero() || p.kubernetesLogLines.Load() != 1 {
		t.Fatalf("recovery failed to drain and close the previous gap: %+v", cur)
	}
	reachable.Store(false)
	now = now.Add(2 * time.Hour)
	poll()
	if row := p.sourceObservations[key]; row.GapEvents != 2 || p.kubernetesLogCursorGaps.Load() != 2 {
		t.Fatalf("a subsequent outage did not report a distinct gap: %+v", row)
	}
}

func TestBacklogUsesUnreadRecordTimeInsteadOfIdleCursor(t *testing.T) {
	var budget atomic.Int64
	budget.Store(1)
	ts := time.Now().UTC().Add(-time.Second).Truncate(time.Second)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// A concurrent reader spends the shared budget after this source opens.
		budget.Store(0)
		fmt.Fprintf(w, "%s newly-arrived\n", ts.Format(time.RFC3339Nano))
	}))
	defer server.Close()
	client, _ := kubernetes.NewForConfig(&rest.Config{Host: server.URL})
	p := NewPipeline(Config{Enabled: true}, nil)
	c := newKubernetesLogCollectorWithClient(p, client)
	target := kubernetesLogTarget{pod: corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "idle"}}, container: "app"}
	old := ts.Add(-time.Hour)
	c.cursors = map[string]kubernetesLogCursor{logTargetKey(target): {Time: old, Boundary: map[[32]byte]int{}}}
	c.collectCursorTarget(t.Context(), target, &budget)
	cur := c.cursors[logTargetKey(target)]
	testkit.Requiref(t, !(!cur.Time.Equal(old) || !cur.PendingAt.Equal(ts)), "idle period reported as backlog or cursor advanced: %+v", cur)
}

func TestCursorCapacityDeferralRetainsRecordAndBoundsCatchup(t *testing.T) {
	ts := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	var reads atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reads.Add(1)
		fmt.Fprintf(w, "%s retained-record\n", ts.Format(time.RFC3339Nano))
	}))
	defer server.Close()
	client, _ := kubernetes.NewForConfig(&rest.Config{Host: server.URL})
	p := NewPipeline(Config{Enabled: true, QueueSize: 8, KubernetesLogPollInterval: time.Second}, nil)
	for i := 0; i < 8; i++ {
		testkit.Require(t, p.IngestLogLine(t.Context(), "test", "occupied"), "fixture admission failed")
	}
	c := newKubernetesLogCollectorWithClient(p, client)
	target := kubernetesLogTarget{pod: corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "pod"}}, container: "app"}
	var budget atomic.Int64
	budget.Store(10)
	c.collectCursorTarget(t.Context(), target, &budget)
	cur := c.cursors[logTargetKey(target)]
	testkit.Requiref(t, !(!cur.PendingAt.Equal(ts) || !cur.Time.Before(ts) || cur.NextAttempt.IsZero() || p.dropped.Load() != 0 || p.kubernetesLogAdmissionDeferred.Load() != 1), "invalid deferral: %+v", cur)
	row := p.sourceObservations[logTargetKey(target)]
	testkit.Requiref(t, !(row.Outcome != "queue_rejected" || row.LastAdmission == nil || row.LastAdmission.Reason != "ordinary_slots" || row.LastAdmission.ComparedValue != 9 || row.LastAdmission.ComparedLimit != 7), "cursor lost exact admission rejection: %+v", row)
	rejectedAt := row.LastAdmission.ObservedAt
	c.catchupCursorTargets(t.Context(), []kubernetesLogTarget{target}, &budget)
	testkit.Require(t, !(reads.Load() != 1 || budget.Load() != 10), "catchup retried saturated source")
	for len(p.queue) > 0 {
		q := <-p.queue
		p.queuedBytes.Add(-int64(len(q.payload)))
		p.ordinaryQueuedSlots.Add(-1)
		p.queueDepth.Add(-1)
	}
	cur.NextAttempt = time.Time{}
	c.cursors[logTargetKey(target)] = cur
	c.collectCursorTarget(t.Context(), target, &budget)
	testkit.Require(t, !(reads.Load() != 2 || p.kubernetesLogLines.Load() != 1 || p.dropped.Load() != 0 || !c.cursors[logTargetKey(target)].PendingAt.IsZero()), "retained record failed to resume")
	row = p.sourceObservations[logTargetKey(target)]
	testkit.Require(t, !(row.Outcome != "drained" || row.LastAdmission == nil || !row.LastAdmission.ObservedAt.Equal(rejectedAt)), "successful cursor read erased or renewed admission evidence")
}
