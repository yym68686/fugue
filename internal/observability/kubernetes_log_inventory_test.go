package observability

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
)

func TestReceiverDoesNotDiscoverPodsUntilAuthorized(t *testing.T) {
	var requests atomic.Int32
	cfg := Config{KubernetesLogNodeName: "node", KubernetesLogNamespaces: []string{"ns"}}
	c, p := coverageCollector(t, cfg, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/namespaces/ns/pods" {
			t.Errorf("receiver attempted discovery outside its authorized namespace: %s", r.URL.Path)
		}
		requests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("watch") == "true" {
			w.WriteHeader(http.StatusOK)
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			return
		}
		_ = json.NewEncoder(w).Encode(corev1.PodList{ListMeta: metav1.ListMeta{ResourceVersion: "101"}})
	})
	p.ctx = t.Context()
	c.nodeReader = &nodeLogReader{}
	holder := ""
	api := &checkpointLeaseAPI{lease: &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{logCheckpointReceiverNodeAnnotation: "node-uid"}},
		Spec:       coordinationv1.LeaseSpec{HolderIdentity: &holder},
	}, updateErr: errors.New("an unselected receiver cannot update its lease")}
	c.checkpoint = checkpointStore(t, api)
	c.checkpoint.requireReceiver = true
	loaded := false
	assertStandby := func() {
		t.Helper()
		outcome, err := c.collectCheckpointedCycle(t.Context(), &loaded)
		if err != nil || outcome != "standby" || c.podInventory != nil || requests.Load() != 0 || loaded || c.checkpoint.acquired {
			t.Fatalf("unselected receiver did not stay idle: outcome=%s err=%v", outcome, err)
		}
	}
	assertStandby()
	api.lease.Annotations[logCheckpointSeedOriginAnnotation] = "reserved"
	assertStandby()
	// A malformed or unknown empty Lease must not look like a valid
	// reservation; keep surfacing missing or corrupt checkpoint state.
	api.lease.Annotations = map[string]string{logCheckpointReceiverNodeAnnotation: "node-uid", logCheckpointPointerAnnotation: "invalid"}
	if outcome, err := c.collectCheckpointedCycle(t.Context(), &loaded); err == nil || outcome != "unavailable" ||
		requests.Load() != 0 || loaded || c.checkpoint.acquired {
		t.Fatalf("invalid checkpoint did not fail closed: outcome=%s err=%v", outcome, err)
	}
	// Exercise the running watch's teardown separately from the simulated
	// authorization failure; no next discovery is allowed on that worker.
	c.startPodInventory(t.Context())
	t.Cleanup(c.stopPodInventory)
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for requests.Load() < 2 {
		select {
		case <-deadline.C:
			t.Fatal("authorized discovery did not start")
		case <-tick.C:
		}
	}
	api.err = errors.New("receiver authority unavailable")
	if outcome, err := c.collectCheckpointedCycle(t.Context(), &loaded); err == nil || outcome != "unavailable" ||
		c.podInventory != nil || c.stopInventory != nil {
		t.Fatalf("could not fence receiver discovery: outcome=%s err=%v", outcome, err)
	}
}

func TestNodeLogInventoryUsesOneListForMultipleCycles(t *testing.T) {
	pod := runningLogPod("app")
	pod.UID, pod.ResourceVersion = "first", "101"
	pod.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "OMIT", Value: "fixture"}}
	pod.Labels = map[string]string{kubernetesLabelFugueTenantID: "tenant", "discard": "fixture"}
	outside := runningLogPod("outside")
	outside.Namespace = "outside"
	outside.UID = "outside-uid"
	rotated := pod.DeepCopy()
	rotated.TypeMeta = metav1.TypeMeta{Kind: "Pod", APIVersion: "v1"}
	rotated.ResourceVersion = "102"
	rotated.Status.ContainerStatuses[0].RestartCount = 1
	rotated.Status.ContainerStatuses[0].LastTerminationState.Terminated = &corev1.ContainerStateTerminated{
		ContainerID: "containerd://previous", FinishedAt: metav1.Now(), Message: "omit",
	}
	var lists, watches atomic.Int32
	send := make(chan struct{})
	closeWatch := make(chan struct{})
	cfg := Config{KubernetesLogNodeName: "node", KubernetesLogNamespaces: []string{"ns"}}
	c, _ := coverageCollector(t, cfg, func(w http.ResponseWriter, r *http.Request) {
		values := r.URL.Query()
		if values.Get("fieldSelector") != "spec.nodeName=node" || values.Get("labelSelector") != "fixture=managed" {
			t.Errorf("unscoped request: %s", r.URL)
		}
		w.Header().Set("Content-Type", "application/json")
		if values.Get("watch") != "true" {
			lists.Add(1)
			if values.Get("limit") != "500" {
				t.Errorf("unbounded list: %s", r.URL)
			}
			_ = json.NewEncoder(w).Encode(corev1.PodList{
				ListMeta: metav1.ListMeta{ResourceVersion: "101"}, Items: []corev1.Pod{pod, outside},
			})
			return
		}
		watches.Add(1)
		if values.Get("resourceVersion") != "101" || values.Get("timeoutSeconds") == "" {
			t.Errorf("unfenced or unbounded watch: %s", r.URL)
		}
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		select {
		case <-send:
		case <-r.Context().Done():
			return
		}
		_ = json.NewEncoder(w).Encode(struct {
			Type   watch.EventType `json:"type"`
			Object *corev1.Pod     `json:"object"`
		}{watch.Modified, rotated})
		w.(http.Flusher).Flush()
		select {
		case <-closeWatch:
		case <-r.Context().Done():
		}
	})
	localInventory := &logPodInventory{}
	c.podInventory = []*logPodInventory{localInventory}
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		localInventory.run(ctx, c.client.CoreV1().Pods("ns"), c.logPodListOptions("fixture=managed"),
			func(p *corev1.Pod) bool { return p.Namespace == "ns" && p.Spec.NodeName == "node" },
			func(err error) { t.Errorf("inventory watch: %v", err) })
	}()
	defer func() { stop(); <-done }()
	eventually := func(try func() bool) {
		t.Helper()
		for until := time.Now().Add(3 * time.Second); time.Now().Before(until); {
			if try() {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatal("inventory state did not converge")
	}
	eventually(func() bool {
		pods, err := localInventory.snapshot()
		return err == nil && len(pods) == 1
	})
	for range 20 {
		targets, inventory, ok := c.kubernetesLogTargets(ctx, "fixture=managed")
		if !ok || inventory.matchedPods != 1 || len(targets) != 1 || targets[0].pod.UID != "first" ||
			len(targets[0].pod.Spec.Containers[0].Env) != 0 ||
			targets[0].pod.Labels[kubernetesLabelFugueTenantID] != "tenant" || targets[0].pod.Labels["discard"] != "" {
			t.Fatal("watch changed source coverage, identity, or retained unnecessary Pod metadata")
		}
	}
	if lists.Load() != 1 || watches.Load() != 1 {
		t.Fatalf("cycles repeated discovery: lists=%d watches=%d", lists.Load(), watches.Load())
	}
	close(send)
	eventually(func() bool {
		targets, _, ok := c.kubernetesLogTargets(ctx, "fixture=managed")
		if !ok || len(targets) != 2 || targets[0].previous == targets[1].previous {
			return false
		}
		for _, target := range targets {
			if target.previous {
				return !logTargetFinishedAt(target).IsZero()
			}
		}
		return false
	})
	close(closeWatch)
	eventually(func() bool {
		_, _, ok := c.kubernetesLogTargets(ctx, "fixture=managed")
		return !ok
	})
}

func TestNodeLogInventoryDoesNotAdvanceOnPartialScope(t *testing.T) {
	first, second := &logPodInventory{}, &logPodInventory{}
	first.pods = make(map[string]*corev1.Pod)
	first.setAvailable(true)
	cfg := Config{KubernetesLogNodeName: "node", KubernetesLogNamespaces: []string{"ns", "other"}}
	c, _ := coverageCollector(t, cfg, func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("partial inventory triggered a fallback API list: %s", r.URL)
		http.Error(w, "forbidden", http.StatusForbidden)
	})
	pod := runningLogPod("only-in-first-scope")
	pod.Spec.NodeName = "node"
	if err := first.apply(watch.Added, &pod, true); err != nil {
		t.Fatal(err)
	}
	c.podInventory = []*logPodInventory{first, second}
	if targets, coverage, ok := c.kubernetesLogTargets(t.Context(), ""); ok || len(targets) != 0 || coverage.matchedPods != 0 {
		t.Fatalf("used partially synchronized scope: targets=%v coverage=%+v", targets, coverage)
	}
	second.setAvailable(true)
	if targets, coverage, ok := c.kubernetesLogTargets(t.Context(), ""); !ok || len(targets) != 1 || coverage.matchedPods != 1 {
		t.Fatalf("complete scopes did not converge: targets=%v coverage=%+v", targets, coverage)
	}
}

func TestNodeLogInventoryRejectsReplacementTombstoneAndCapacityOverflow(t *testing.T) {
	newPod := runningLogPod("app")
	newPod.UID = "new"
	oldPod := newPod.DeepCopy()
	oldPod.UID = "old"
	i := &logPodInventory{pods: make(map[string]*corev1.Pod), available: true}
	if err := i.apply(watch.Added, &newPod, true); err != nil {
		t.Fatal(err)
	}
	if err := i.apply(watch.Deleted, oldPod, true); err != nil {
		t.Fatal(err)
	}
	if got, err := i.snapshot(); err != nil || len(got) != 1 || got[0].UID != "new" {
		t.Fatal("a delayed deletion removed the replacement")
	}
	for n := range logInventoryMaxPods - 1 {
		i.pods[time.Unix(int64(n), 0).String()] = &newPod
	}
	outside := runningLogPod("new-source")
	if err := i.apply(watch.Added, &outside, true); err == nil || len(i.pods) != logInventoryMaxPods {
		t.Fatal("capacity overflow silently truncated or expanded the inventory")
	}
}
