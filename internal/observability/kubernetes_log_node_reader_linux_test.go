//go:build linux

package observability

import (
	"compress/gzip"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func newNodeReaderFixture(t *testing.T) (*nodeLogReader, kubernetesLogTarget, string) {
	t.Helper()
	root := t.TempDir()
	target := kubernetesLogTarget{pod: corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "fixture-ns", Name: "fixture-pod", UID: "fixture-uid"},
		Spec:       corev1.PodSpec{NodeName: "fixture-node"},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "app", RestartCount: 1,
			LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{}}}}},
	}, container: "app"}
	dir := filepath.Join(root, "fixture-ns_fixture-pod_fixture-uid", "app")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	reader, err := newNodeLogReader(root, "fixture-node")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reader.Close() })
	return reader, target, dir
}

func TestNodeCRICollectorKeepsReceiptFrontierAcrossRotationWithoutAPILogRequests(t *testing.T) {
	reader, target, dir := newNodeReaderFixture(t)
	currentAt := time.Now().UTC().Add(-time.Second)
	firstAt, secondAt := currentAt.Add(-time.Second), currentAt
	write := func(name, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	line := func(at time.Time, msg string) string {
		return at.Format(time.RFC3339Nano) + " stdout F " + msg + "\n"
	}
	write("1.log", line(firstAt, "already-seen"))
	target.pod.Spec.Containers = []corev1.Container{{Name: target.container}}
	target.pod.Status.ContainerStatuses[0].State.Running = &corev1.ContainerStateRunning{}
	target.pod.Status.ContainerStatuses[0].LastTerminationState = corev1.ContainerState{}
	foreign := *target.pod.DeepCopy()
	foreign.Spec.NodeName = "other-node"
	var discovery, payload atomic.Int32
	c, pipeline := coverageCollector(t, Config{
		Enabled: true, KubernetesLogNodeName: target.pod.Spec.NodeName,
		KubernetesLogNamespaces: []string{target.pod.Namespace}, QueueSize: 32,
	}, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/namespaces/"+target.pod.Namespace+"/pods" {
			payload.Add(1)
			http.Error(w, "API log endpoint not allowed", http.StatusForbidden)
			return
		}
		discovery.Add(1)
		if r.URL.Query().Get("fieldSelector") != "spec.nodeName="+target.pod.Spec.NodeName {
			t.Error("discovery is not scoped to one node")
		}
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("watch") == "true" {
			w.WriteHeader(http.StatusOK)
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			return
		}
		_ = json.NewEncoder(w).Encode(corev1.PodList{
			ListMeta: metav1.ListMeta{ResourceVersion: "101"},
			Items:    []corev1.Pod{target.pod, foreign},
		})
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
		if time.Now().After(deadline) {
			t.Fatal("node-scoped LIST/WATCH did not synchronize")
		}
		time.Sleep(5 * time.Millisecond)
	}
	// This fixture tests rotation and receipts, not the Lease write. The
	// inventory above runs in a separate goroutine without using the Lease.
	c.checkpoint = nil
	c.clock = func() time.Time { return currentAt.Add(time.Second) }
	check := func(expected string, at time.Time) {
		t.Helper()
		c.collectOnce(t.Context())
		if len(pipeline.queue) != 1 || pipeline.kubernetesLogSelectedTargets.Load() != 1 {
			t.Fatalf("unscoped discovery or unexpected deliveries: %d queued", len(pipeline.queue))
		}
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
	for name, line := range map[string]string{
		"0.log": "2026-01-01T00:00:00Z stderr F previous\n",
		"1.log": "2026-01-01T00:00:01Z stderr F tail\n2026-01-01T00:00:02Z stdout F now\n",
		"2.log": "2026-01-01T00:00:03Z stderr F different restart\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(line), 0600); err != nil {
			t.Fatal(err)
		}
	}
	file, err := os.Create(filepath.Join(dir, "1.log.20260101-000001.gz"))
	if err != nil {
		t.Fatal(err)
	}
	z := gzip.NewWriter(file)
	_, err = io.WriteString(z, "2026-01-01T00:00:00Z stderr P rotated-\n")
	if err != nil || z.Close() != nil || file.Close() != nil {
		t.Fatal("failed to write fixture archive")
	}
	read := func(target kubernetesLogTarget) string {
		t.Helper()
		stream, err := reader.open(t.Context(), target, 1024)
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()
		body, err := io.ReadAll(stream)
		if err != nil {
			t.Fatal(err)
		}
		return string(body)
	}
	if got := read(target); got != "2026-01-01T00:00:00Z rotated-tail\n2026-01-01T00:00:02Z now\n" {
		t.Fatalf("missed or reordered rotation and CRI stream fragments: %q", got)
	}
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
	if err := os.WriteFile(filepath.Join(dir, "1.log"), []byte(at.Format(time.RFC3339Nano)+" stdout F local\n"), 0600); err != nil {
		t.Fatal(err)
	}
	var remoteReads, unexpectedReads atomic.Int32
	c, p := coverageCollector(t, Config{
		Enabled: true, KubernetesLogNodeName: local.pod.Spec.NodeName, KubernetesLogOtherNodesViaAPI: true,
		KubernetesLogNamespaces: []string{local.pod.Namespace}, QueueSize: 32,
	}, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/pods" {
			if r.URL.Query().Get("fieldSelector") != "" {
				t.Error("hybrid discovery excluded remote nodes")
			}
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
	if len(got) != 2 || !strings.Contains(strings.Join(got, "\n"), "local") || !strings.Contains(strings.Join(got, "\n"), "remote") {
		t.Fatalf("hybrid collection lost a source: %q", got)
	}
	if p.kubernetesLogLocalLines.Load() != 1 || p.kubernetesLogAPILines.Load() != 1 {
		t.Fatal("transport counters do not distinguish local and remote admissions")
	}
	if err := os.Remove(filepath.Join(dir, "1.log")); err != nil {
		t.Fatal(err)
	}
	c.collectOnce(t.Context())
	if unexpectedReads.Load() != 0 || remoteReads.Load() < 1 || p.kubernetesLogSelectedTargets.Load() != 2 {
		t.Fatalf("local fallback or remote coverage regression: unexpected=%d remote=%d", unexpectedReads.Load(), remoteReads.Load())
	}
}

func TestNodeLogDoesNotFollowSymlinksOrOpenNonRegularLogFiles(t *testing.T) {
	reader, target, dir := newNodeReaderFixture(t)
	outside := filepath.Join(t.TempDir(), "unrelated.log")
	if err := os.WriteFile(outside, []byte("unrelated"), 0600); err != nil {
		t.Fatal(err)
	}
	name := filepath.Join(dir, "1.log")
	if err := os.Symlink(outside, name); err != nil {
		t.Fatal(err)
	}
	if stream, err := reader.open(t.Context(), target, 1024); err == nil || stream != nil {
		t.Fatal("reader followed a symbolic link")
	}
	if err := os.Remove(name); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mkfifo(name, 0600); err != nil {
		t.Fatal(err)
	}
	if stream, err := reader.open(t.Context(), target, 1024); err == nil || stream != nil {
		t.Fatal("reader accepted a non-regular log source")
	}
	target.pod.Spec.NodeName = "another-node"
	if stream, err := reader.open(t.Context(), target, 1024); err == nil || stream != nil || logReadErrorClass(err) != "rotation_identity_invalid" {
		t.Fatal("reader accepted metadata from another node")
	}
}
