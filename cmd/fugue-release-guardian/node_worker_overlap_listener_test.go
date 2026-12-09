package main

import (
	"fugue/internal/testkit"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func TestNodeWorkerLocalCanaryUsesOnlyIsolatedOverlapCandidate(t *testing.T) {
	_, _, j := nodeWorkerRuntimeFixture(t)
	worker := nodeWorkerProcess{target: "192.0.2.7:38443", pod: corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{UID: types.UID(j.CandidateWorkerUID)},
		Status:     corev1.PodStatus{PodIP: "10.0.0.5", HostIP: "192.0.2.7"},
	}}
	j.FixedTransport = true
	if got, err := nodeWorkerLocalCanaryListener(j, worker); err != nil || got != worker.target {
		t.Fatalf("fixed candidate listener = %q, %v", got, err)
	}
	j.FixedTransport = false
	if got, err := nodeWorkerLocalCanaryListener(j, worker); err != nil || got != "10.0.0.5:38443" {
		t.Fatalf("isolated candidate listener = %q, %v", got, err)
	}
	worker.pod.UID = types.UID(j.PredecessorWorkerUID)
	worker.target = "192.0.2.7:28443"
	if got, err := nodeWorkerLocalCanaryListener(j, worker); err != nil || got != worker.target {
		t.Fatalf("retained worker listener = %q, %v", got, err)
	}
	j.FixedTransport, j.OverlapPredecessor = true, true
	testkit.WantErr(t, testkit.Err(nodeWorkerLocalCanaryListener(j, worker)), "accepted a fixed listener as the retained overlap worker")
	worker.target = "192.0.2.7:38443"
	if got, err := nodeWorkerLocalCanaryListener(j, worker); err != nil || got != "10.0.0.5:38443" {
		t.Fatalf("isolated retained listener = %q, %v", got, err)
	}
	j.FixedTransport, j.OverlapPredecessor = false, false
	worker.pod.UID = types.UID(j.CandidateWorkerUID)
	for _, ip := range []string{"", "192.0.2.7", "127.0.0.1", "::ffff:10.0.0.5"} {
		worker.pod.Status.PodIP = ip
		if _, err := nodeWorkerLocalCanaryListener(j, worker); err == nil {
			t.Errorf("accepted non-isolated candidate address %q", ip)
		}
	}
	worker.pod.Status.PodIP, worker.pod.Spec.HostNetwork = "10.0.0.5", true
	testkit.WantErr(t, testkit.Err(nodeWorkerLocalCanaryListener(j, worker)), "accepted host-network candidate")
	worker.pod.Spec.HostNetwork = false
	worker.pod.Status.PodIP, worker.pod.Status.HostIP = "fd00::1", "fd00:0:0:0:0:0:1"
	testkit.WantErr(t, testkit.Err(nodeWorkerLocalCanaryListener(j, worker)), "accepted a differently formatted host address as the isolated listener")
}
