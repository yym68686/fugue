package observability

import (
	"context"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
)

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
	c.podInventory = &logPodInventory{}
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.podInventory.run(ctx, c.client.CoreV1().Pods(""), c.logPodListOptions("fixture=managed"),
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
		pods, err := c.podInventory.snapshot()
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
