package main

import (
	"context"
	corev1 "k8s.io/api/core/v1"
	"net/netip"
	"testing"
)

func TestWorkerProbeAndFrontTargetStayBoundToOneListener(t *testing.T) {
	a, _, j := nodeWorkerRuntimeFixture(t)
	r, err := a.observeNodeWorkerRuntime(context.Background(), j, true, true)
	if err != nil {
		t.Fatal(err)
	}
	if r.prior.probe.String() != "10.0.0.4:28443" || r.prior.target != "192.0.2.7:28443" ||
		r.next.probe.String() != "10.0.0.5:38443" || r.next.target != "192.0.2.7:38443" {
		t.Fatal("retained and overlap Workers must keep distinct Pod probes and Front targets")
	}
	host := netip.MustParseAddr("192.0.2.7")
	observe := func(pod corev1.Pod, port uint16) (nodeWorkerProcess, error) {
		return observeNodeWorkerProcess([]corev1.Pod{pod}, r.front, j.CandidateWorkerUID, j.Candidate, host, port)
	}
	fixed := r.next.pod.DeepCopy()
	port := &fixed.Spec.Containers[1].Ports[0]
	port.HostPort, port.ContainerPort = 18443, 18443
	j.FixedTransport = true
	proc, err := observe(*fixed, j.CandidateHTTPSPort())
	if err != nil {
		t.Fatal(err)
	}
	if proc.probe.String() != "10.0.0.5:18443" || proc.target != "192.0.2.7:18443" {
		t.Fatal("fixed candidate probed via the public host or changed the Front target")
	}
	if _, err := observe(*fixed, 38443); err == nil {
		t.Fatal("accepted fixed listener for overlap port")
	}
	port.ContainerPort = 28443
	if _, err := observe(*fixed, 18443); err == nil {
		t.Fatal("accepted container and host port disagreement")
	}
	port.ContainerPort = 18443
	fixed.Status.PodIP = "10.0.0.6"
	moved, err := observe(*fixed, 18443)
	if err != nil {
		t.Fatal(err)
	}
	if proc.sameBinding(moved) {
		t.Fatal("ignored Pod address change during verification")
	}
	for _, ip := range []string{"", "192.0.2.7", "127.0.0.1", "::ffff:10.0.0.5", "0.0.0.0", "fe80::5%eth0"} {
		fixed.Status.PodIP = ip
		if _, err := observe(*fixed, 18443); err == nil {
			t.Errorf("accepted non-isolated Pod address %q", ip)
		}
	}
	fixed.Status.PodIP, fixed.Spec.HostNetwork = "10.0.0.5", true
	if _, err := observe(*fixed, 18443); err == nil {
		t.Fatal("accepted host-network candidate")
	}
	fixed.Spec.HostNetwork = false
	host = netip.MustParseAddr("fd00::1")
	r.front.Status.HostIP = host.String()
	fixed.Status.HostIP, fixed.Status.PodIP = host.String(), "fd00:0:0:0:0:0:0:1"
	if _, err := observe(*fixed, 18443); err == nil {
		t.Fatal("accepted alias for node address")
	}
}
