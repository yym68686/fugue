package sshcontrol

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"fugue/internal/managedssh"
	"fugue/internal/sshidentity"
	"fugue/internal/testkit"
	"golang.org/x/crypto/ssh"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

type observationTransport func(*http.Request) (*http.Response, error)

func (f observationTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestKubernetesObserveBindsKnownPreviousArtifactBeforePendingAcceptance(test *testing.T) {
	ctx := context.Background()
	r, _, tenantID, appID := projectionFixture(test)
	state, err := r.Store.GetManagedSSHControl(tenantID, appID)
	if err != nil {
		test.Fatal(err)
	}
	slot := *state.Active
	desired := slot.Artifact
	desired.Digest = "sha256:" + strings.Repeat("e", 64)
	desired.Configuration.Generation++
	slot.BeginApply(desired, time.Now().UTC())
	evidence := *slot.Evidence
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "server", Namespace: slot.Namespace, UID: "server-pod", Labels: slotLabels(slot)}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "ssh", Image: slot.Release.Image}}}, Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.0.0.2", ContainerStatuses: []corev1.ContainerStatus{{Name: "ssh", ContainerID: "containerd://server", Ready: true}}}}
	service := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: slot.ID, Namespace: slot.Namespace, UID: "service", Labels: slotLabels(slot)}, Spec: corev1.ServiceSpec{Type: corev1.ServiceTypeClusterIP, ClusterIP: "10.0.0.3", Selector: map[string]string{"fugue.pro/ssh-instance": slot.ID}}}
	ready := true
	endpoints := &discoveryv1.EndpointSlice{ObjectMeta: metav1.ObjectMeta{Name: "endpoints", Namespace: slot.Namespace, Labels: map[string]string{"kubernetes.io/service-name": slot.ID}, OwnerReferences: []metav1.OwnerReference{{Kind: "Service", UID: service.UID}}}, Endpoints: []discoveryv1.Endpoint{{Conditions: discoveryv1.EndpointConditions{Ready: &ready}, TargetRef: &corev1.ObjectReference{Kind: "Pod", UID: pod.UID, Namespace: slot.Namespace}}}}
	client := fake.NewClientset(pod, service, endpoints)
	probes, requests := 0, 0
	runtime := &KubernetesRuntime{client: client, httpClient: &http.Client{Transport: observationTransport(func(*http.Request) (*http.Response, error) {
		requests++
		if requests%2 == 1 {
			return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: io.NopCloser(strings.NewReader("snapshot changed"))}, nil
		}
		raw, err := json.Marshal(evidence)
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(string(raw)))}, err
	})}, probeSSH: func(context.Context, string, ssh.PublicKey, time.Duration) (sshidentity.Observation, error) {
		probes++
		return sshidentity.Observation{KeyExchangeVerified: true, IdentityMatched: true}, nil
	}}
	observed, err := runtime.Observe(ctx, slot)
	if err != nil || observed.ArtifactDigest != slot.LoadedArtifact.Digest || probes != 2 || requests != 2 {
		test.Fatal("known loaded authorization rejected or binding probes skipped", err, probes)
	}
	slot.Evidence = &observed
	if slot.Verified(time.Now()) || !slot.Serving(time.Now()) {
		test.Fatal("pending observation verified desired")
	}
	evidence.ArtifactDigest = "sha256:" + strings.Repeat("f", 64)
	if _, err := runtime.Observe(ctx, slot); err == nil {
		test.Fatal("unknown digest accepted by runtime")
	}
	evidence = *slot.LastValidEvidence
	evidence.ServerPodUID = "replacement-pod"
	if _, err := runtime.Observe(ctx, slot); err == nil {
		test.Fatal("receipt crossed server pod identity")
	}
	evidence = *slot.LastValidEvidence
	slot.Artifact.Configuration.Keys = nil
	if _, err := runtime.Observe(ctx, slot); err == nil {
		test.Fatal("revoked loaded grants accepted by runtime")
	}
}

func TestReadinessRecaptureRemainsBoundedAndCancellationAware(test *testing.T) {
	for _, status := range []int{http.StatusServiceUnavailable, http.StatusTooManyRequests, http.StatusForbidden} {
		requests := 0
		var waits []time.Duration
		runtime := &KubernetesRuntime{httpClient: &http.Client{Transport: observationTransport(func(*http.Request) (*http.Response, error) {
			requests++
			return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader("unavailable"))}, nil
		})}}
		captureDelay := func(_ context.Context, delay time.Duration) error {
			waits = append(waits, delay)
			return nil
		}
		if _, err := runtime.runtimeEvidenceWithBackoff(context.Background(), "http://runtime/readyz", captureDelay); !errors.Is(err, managedssh.ErrUnavailable) {
			test.Fatal("persistent failure admitted", status, err)
		}
		wanted := 2
		if status == http.StatusForbidden {
			wanted = 1
		}
		if requests != wanted || len(waits) != wanted-1 {
			test.Fatal("retry was not bounded", status, requests, waits)
		}
		if status == http.StatusServiceUnavailable && (waits[0] <= 2*time.Second || waits[0] > 3*time.Second) {
			test.Fatal("recapture did not wait past the runtime cooldown", waits)
		}
		if status == http.StatusTooManyRequests && (waits[0] <= 0 || waits[0] >= time.Second) {
			test.Fatal("contention recapture should use a shorter bounded delay", waits)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	requests := 0
	runtime := &KubernetesRuntime{httpClient: &http.Client{Transport: observationTransport(func(*http.Request) (*http.Response, error) {
		requests++
		cancel()
		return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: io.NopCloser(strings.NewReader("changed"))}, nil
	})}}
	if _, err := runtime.runtimeEvidence(ctx, "http://runtime/readyz"); !errors.Is(err, context.Canceled) || requests != 1 {
		test.Fatal("cancelled observation retried", err, requests)
	}
}

func TestReadinessRecaptureCanObserveRecoveryAfterRuntimeCooldown(t *testing.T) {
	var elapsed time.Duration
	calls := 0
	runtime := &KubernetesRuntime{httpClient: &http.Client{Transport: observationTransport(func(*http.Request) (*http.Response, error) {
		calls++
		if elapsed <= 2*time.Second {
			return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: io.NopCloser(strings.NewReader("cooldown"))}, nil
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"server_pod_uid":"ready-fixture"}`))}, nil
	})}}
	evidence, err := runtime.runtimeEvidenceWithBackoff(context.Background(), "http://runtime/readyz", func(_ context.Context, delay time.Duration) error {
		elapsed += delay
		return nil
	})
	testkit.Requiref(t, !(err != nil || evidence.ServerPodUID != "ready-fixture" || calls != 2), "failed to recapture after runtime cooldown: evidence=%+v calls=%d err=%v", evidence, calls, err)
}
