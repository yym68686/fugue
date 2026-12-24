//go:build linux

package observability

import (
	"compress/gzip"
	"encoding/json"
	"fugue/internal/testkit"
	"golang.org/x/sys/unix"
	"io"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func newNodeReaderFixture(t *testing.T) (*nodeLogReader, kubernetesLogTarget, string) {
	t.Helper()
	root := t.TempDir()
	target := kubernetesLogTarget{pod: corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "fixture-ns", Name: "fixture-pod", UID: "fixture-uid"}, Spec: corev1.PodSpec{NodeName: "fixture-node"}, Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "app", RestartCount: 1, LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{}}}}}}, container: "app"}
	dir := filepath.Join(root, "fixture-ns_fixture-pod_fixture-uid", "app")
	mustNoErr(t, os.MkdirAll(dir, 0700))
	reader := testkit.Must(newNodeLogReader(root, "fixture-node"))(t)
	t.Cleanup(func() { _ = reader.Close() })
	return reader, target, dir
}

func TestNodeCRICollectorKeepsReceiptFrontierAcrossRotationWithoutAPILogRequests(t *testing.T) {
	reader, target, dir := newNodeReaderFixture(t)
	currentAt := time.Now().UTC().Add(-time.Second)
	firstAt, secondAt := currentAt.Add(-time.Second), currentAt
	write := func(name, body string) {
		t.Helper()
		mustNoErr(t, os.WriteFile(filepath.Join(dir, name), []byte(body), 0600))
	}
	line := func(at time.Time, msg string) string { return at.Format(time.RFC3339Nano) + " stdout F " + msg + "\n" }
	write("1.log", line(firstAt, "already-seen"))
	target.pod.Spec.Containers = []corev1.Container{{Name: target.container}}
	target.pod.Status.ContainerStatuses[0].State.Running = &corev1.ContainerStateRunning{}
	target.pod.Status.ContainerStatuses[0].LastTerminationState = corev1.ContainerState{}
	foreign := *target.pod.DeepCopy()
	foreign.Spec.NodeName = "other-node"
	var discovery, payload atomic.Int32
	c, pipeline := coverageCollector(t, Config{Enabled: true, KubernetesLogNodeName: target.pod.Spec.NodeName, KubernetesLogNamespaces: []string{target.pod.Namespace}, QueueSize: 32}, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/namespaces/"+target.pod.Namespace+"/pods" {
			payload.Add(1)
			http.Error(w, "API log endpoint not allowed", http.StatusForbidden)
			return
		}
		discovery.Add(1)
		testkit.Check(t, r.URL.Query().Get("fieldSelector") == "spec.nodeName="+target.pod.Spec.NodeName, "discovery is not scoped to one node")
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("watch") == "true" {
			w.WriteHeader(http.StatusOK)
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			return
		}
		_ = json.NewEncoder(w).Encode(corev1.PodList{ListMeta: metav1.ListMeta{ResourceVersion: "101"}, Items: []corev1.Pod{target.pod, foreign}})
	})
	c.nodeReader, c.deliveries = reader, &logDeliveryTracker{}
	c.checkpoint = &logCheckpoint{requireReceiver: true}
	pipeline.ctx = t.Context()
	c.startPodInventory(t.Context())
	t.Cleanup(c.stopPodInventory)
	deadline := time.Now().Add(3 * time.Second)
	for {
		if _, err := c.podInventory[0].snapshot(); err == nil {
			break
		}
		testkit.Require(t, !time.Now().After(deadline), "node-scoped LIST/WATCH did not synchronize")
		time.Sleep(5 * time.Millisecond)
	}
	// This fixture tests rotation and receipts, not the Lease write. The
	// inventory above runs in a separate goroutine without using the Lease.
	c.checkpoint = nil
	c.clock = func() time.Time { return currentAt.Add(time.Second) }
	check := func(expected string, at time.Time) {
		t.Helper()
		c.collectOnce(t.Context())
		testkit.Requiref(t, !(len(pipeline.queue) != 1 || pipeline.kubernetesLogSelectedTargets.Load() != 1), "unscoped discovery or unexpected deliveries: %d queued", len(pipeline.queue))
		record := <-pipeline.queue
		var event Event
		if err := json.Unmarshal(record.payload, &event); err != nil || event.Message != expected {
			t.Fatalf("unexpected record %q: %v", event.Message, err)
		}
		key := logCheckpointKey(logTargetKey(target))
		before, err := c.checkpointState()
		if pos := before.Sources[key]; err != nil || pos.Time != at.UnixNano() || pos.Drained != 0 || pos.Complete {
			t.Fatal("queue admission was used as a backend receipt", err)
		}
		// The boundary stored at the inclusive frontier is a witness that
		// the record existed, not proof of delivery or a replay exclusion.
		restarted := newKubernetesLogCollectorWithClient(NewPipeline(pipeline.cfg, nil), c.client)
		restarted.nodeReader, restarted.clock, restarted.restored = reader, c.clock, before.Sources
		rotationPoll(t, restarted, target)
		if got := rotationMessages(t, restarted.pipeline); len(got) != 1 || got[0] != expected {
			t.Fatalf("restart did not replay the unacknowledged record: %q", got)
		}
		record.delivery.finish(true)
		after, err := c.checkpointState()
		if pos := after.Sources[key]; err != nil || pos.Time != at.UnixNano() || len(pos.Boundary) != 1 || pos.Drained == 0 {
			t.Fatal("acked occurrence was not captured in the checkpoint", err)
		}
	}
	check("already-seen", firstAt)
	write("1.log."+firstAt.Format("20060102-150405"), line(firstAt, "already-seen")+line(secondAt, "rotated"))
	write("1.log", "")
	check("rotated", secondAt)
	c.collectOnce(t.Context())
	if got := rotationMessages(t, pipeline); len(got) != 0 ||
		discovery.Load() != 2 || payload.Load() != 0 || pipeline.kubernetesLogCursorGaps.Load() != 0 {
		t.Fatalf("replayed records, lost rotation evidence, or used an API log path: %q; %d discovery, %d payload", got, discovery.Load(), payload.Load())
	}
}

func TestNodeLogReadsLocalCurrentPreviousAndGzipOrder(t *testing.T) {
	reader, target, dir := newNodeReaderFixture(t)
	for name, line := range map[string]string{"0.log": "2026-01-01T00:00:00Z stderr F previous\n", "1.log": "2026-01-01T00:00:01Z stderr F tail\n2026-01-01T00:00:02Z stdout F now\n", "2.log": "2026-01-01T00:00:03Z stderr F different restart\n"} {
		mustNoErr(t, os.WriteFile(filepath.Join(dir, name), []byte(line), 0600))
	}
	file, err := os.Create(filepath.Join(dir, "1.log.20260101-000001.gz"))
	mustNoErr(t, err)
	z := gzip.NewWriter(file)
	_, err = io.WriteString(z, "2026-01-01T00:00:00Z stderr P rotated-\n")
	testkit.Require(t, !(err != nil || z.Close() != nil || file.Close() != nil), "failed to write fixture archive")
	read := func(target kubernetesLogTarget) string {
		t.Helper()
		stream := testkit.Must(reader.open(t.Context(), target, 1024))(t)
		defer stream.Close()
		body := testkit.Must(io.ReadAll(stream))(t)
		return string(body)
	}
	testkit.Equal(t, read(target), "2026-01-01T00:00:00Z rotated-tail\n2026-01-01T00:00:02Z now\n", "missed or reordered rotation and CRI stream fragments")
	target.previous = true
	if got := read(target); !strings.HasSuffix(got, " previous\n") || strings.Contains(got, "now") {
		t.Fatalf("previous restart has incorrect contents: %q", got)
	}
}

func TestHybridNodeCollectorPreservesRemoteSourcesWithoutLocalAPIFallback(t *testing.T) {
	reader, local, dir := newNodeReaderFixture(t)
	local.pod.Spec.Containers = []corev1.Container{{Name: local.container}}
	local.pod.Status.ContainerStatuses[0].State.Running = &corev1.ContainerStateRunning{}
	local.pod.Status.ContainerStatuses[0].LastTerminationState = corev1.ContainerState{}
	remote := *local.pod.DeepCopy()
	remote.Name, remote.UID, remote.Spec.NodeName = "remote-pod", "remote-uid", "remote-node"
	at := time.Now().UTC().Add(-time.Second)
	mustNoErr(t, os.WriteFile(filepath.Join(dir, "1.log"), []byte(at.Format(time.RFC3339Nano)+" stdout F local\n"), 0600))
	var remoteReads, unexpectedReads atomic.Int32
	c, p := coverageCollector(t, Config{Enabled: true, KubernetesLogNodeName: local.pod.Spec.NodeName, KubernetesLogOtherNodesViaAPI: true, KubernetesLogNamespaces: []string{local.pod.Namespace}, QueueSize: 32}, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/pods" {
			testkit.Check(t, r.URL.Query().Get("fieldSelector") == "", "hybrid discovery excluded remote nodes")
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(corev1.PodList{Items: []corev1.Pod{local.pod, remote}})
			return
		}
		if r.URL.Path != "/api/v1/namespaces/"+remote.Namespace+"/pods/"+remote.Name+"/log" {
			unexpectedReads.Add(1)
			http.Error(w, "only remote payloads may use the API", http.StatusForbidden)
			return
		}
		remoteReads.Add(1)
		_, _ = io.WriteString(w, at.Format(time.RFC3339Nano)+" remote\n")
	})
	c.nodeReader = reader
	c.collectOnce(t.Context())
	got := rotationMessages(t, p)
	testkit.Requiref(t, !(len(got) != 2 || !strings.Contains(strings.Join(got, "\n"), "local") || !strings.Contains(strings.Join(got, "\n"), "remote")), "hybrid collection lost a source: %q", got)
	testkit.Require(t, !(p.kubernetesLogLocalLines.Load() != 1 || p.kubernetesLogAPILines.Load() != 1), "transport counters do not distinguish local and remote admissions")
	mustNoErr(t, os.Remove(filepath.Join(dir, "1.log")))
	c.collectOnce(t.Context())
	testkit.Requiref(t, !(unexpectedReads.Load() != 0 || remoteReads.Load() < 1 || p.kubernetesLogSelectedTargets.Load() != 2), "local fallback or remote coverage regression: unexpected=%d remote=%d", unexpectedReads.Load(), remoteReads.Load())
}

func TestNodeLogDoesNotFollowSymlinksOrOpenNonRegularLogFiles(t *testing.T) {
	reader, target, dir := newNodeReaderFixture(t)
	outside := filepath.Join(t.TempDir(), "unrelated.log")
	mustNoErr(t, os.WriteFile(outside, []byte("unrelated"), 0600))
	name := filepath.Join(dir, "1.log")
	mustNoErr(t, os.Symlink(outside, name))
	if stream, err := reader.open(t.Context(), target, 1024); err == nil || stream != nil {
		t.Fatal("reader followed a symbolic link")
	}
	mustNoErr(t, os.Remove(name))
	mustNoErr(t, unix.Mkfifo(name, 0600))
	if stream, err := reader.open(t.Context(), target, 1024); err == nil || stream != nil {
		t.Fatal("reader accepted a non-regular log source")
	}
	target.pod.Spec.NodeName = "another-node"
	if stream, err := reader.open(t.Context(), target, 1024); err == nil || stream != nil || logReadErrorClass(err) != "rotation_identity_invalid" {
		t.Fatal("reader accepted metadata from another node")
	}
}

// A local disk writer can be between batches when the next cursor lands.
// Its handoff queue has batch capacity, not the event pipeline's capacity.
func TestNodeCRIBurstBackpressureKeepsItsCursor(t *testing.T) {
	for _, stall := range []bool{false, true} {
		name := "writer_resumes"
		if stall {
			name = "writer_stalled"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				reader, target, dir := newNodeReaderFixture(t)
				start := time.Now()
				at := start.Add(-time.Minute).UTC().Format(time.RFC3339Nano)
				body := at + " stdout F first\n" + at + " stdout F second\n"
				mustNoErr(t, os.WriteFile(filepath.Join(dir, "1.log"), []byte(body), 0600))
				cfg := Config{Enabled: true, QueueSize: 32, BatchSize: 1, KubernetesLogSpoolWrite: true, KubernetesLogNodeName: target.pod.Spec.NodeName, KubernetesLogPollInterval: time.Minute, MemoryLimitBytes: 1 << 20}
				p := NewPipeline(cfg, nil)
				p.logSpoolQueue = make(chan queuedEvent, p.cfg.BatchSize)
				c := newKubernetesLogCollectorWithClient(p, nil)
				c.nodeReader = reader
				c.deliveries = &logDeliveryTracker{}
				key := logTargetKey(target)
				var messages []string
				persist := func(q queuedEvent) {
					p.releaseQueueReservation(q)
					var event Event
					mustNoErr(t, json.Unmarshal(q.payload, &event))
					messages = append(messages, event.Message)
					q.delivery.finish(true)
				}
				first := make(chan queuedEvent, 1)
				if !stall {
					go func() {
						time.Sleep(time.Second)
						q := <-p.logSpoolQueue
						first <- q
					}()
				}
				collectStreamTarget(c, t.Context(), target)
				if !stall {
					persist(<-first)
				}
				cur := c.cursors[key]
				if stall {
					if time.Since(start) != logStreamTimeout || cur.PendingAt.IsZero() || p.kubernetesLogLines.Load() != 1 {
						t.Fatalf("disk stall lost progress: elapsed=%v row=%+v", time.Since(start), p.sourceObservations[key])
					}
					if c.nodeRetries[target.pod.Spec.NodeName].Failures != 0 {
						t.Fatal("a full local writer must not quarantine sibling log streams")
					}
					if p.kubernetesLogAdmissionDeferred.Load() != 1 || p.ordinaryQueuedSlots.Load() != 1 || p.queueDepth.Load() != 1 || p.queuedBytes.Load() <= 0 {
						t.Fatal("failed spool send leaked its reservation or delivery")
					}
					persist(<-p.logSpoolQueue)
					time.Sleep(time.Minute)
					collectStreamTarget(c, t.Context(), target)
				} else if time.Since(start) != time.Second || !cur.PendingAt.IsZero() || p.kubernetesLogAdmissionDeferred.Load() != 0 {
					t.Fatalf("temporary disk pressure deferred the record: elapsed=%v row=%+v", time.Since(start), p.sourceObservations[key])
				}
				if len(p.logSpoolQueue) != 1 || c.deliveries.sourceDelivered(key) {
					t.Fatal("cursor advanced past unwritten event")
				}
				persist(<-p.logSpoolQueue)
				if !c.deliveries.sourceDelivered(key) || len(messages) != 2 || messages[0] != "first" || messages[1] != "second" || !c.cursors[key].PendingAt.IsZero() {
					t.Fatalf("unexpected retained delivery after recovery: %v", messages)
				}
				if p.queueDepth.Load() != 0 || p.ordinaryQueuedSlots.Load() != 0 || p.queuedBytes.Load() != 0 || p.dropped.Load() != 0 {
					t.Fatal("backpressure leaked reservations or dropped data")
				}
			})
		})
	}
}
