package releaseguardian

import (
	"encoding/json"
	"io"
	"net/http"
	"net/netip"
	"strings"
	"testing"

	"fugue/internal/edgegroupfront"
	"fugue/internal/releaseguardian/participation"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

func TestObserveParticipationFrontBindsLiveActivationAndListener(t *testing.T) {
	for _, tc := range []struct {
		name, want string
		noRequest  bool
	}{
		{name: "live matches", want: frontMatchesCommitted},
		{name: "stale activation", want: frontSelectionDiffers},
		{name: "foreign backend", want: frontSelectionDiffers},
		{name: "foreign port", want: frontSelectionDiffers},
		{name: "duplicate health field", want: frontSelectionUnreadable},
		{name: "oversized health", want: frontSelectionUnreadable},
		{name: "redirect", want: frontSelectionUnreadable},
		{name: "outside Pod range", want: frontSelectionUnbound, noRequest: true},
		{name: "host network", want: frontSelectionUnbound, noRequest: true},
		{name: "health contract missing", want: frontSelectionUnbound, noRequest: true},
		{name: "other physical node", want: frontSelectionUnbound, noRequest: true},
		{name: "listener bound to another host", want: frontSelectionUnbound, noRequest: true},
		{name: "Caddy not running", want: frontSelectionUnbound, noRequest: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			current := participation.RecoveryWorkerAuthority{Slot: "b", FrontGeneration: 8, BundleGeneration: "serving.p2.r0",
				Source: testSHA, ImageDigest: testDigest}
			ready := func(name string) []corev1.ContainerStatus {
				return []corev1.ContainerStatus{{Name: name, Ready: true, ContainerID: "running-fixture",
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}
			}
			front := &corev1.Pod{
				Spec: corev1.PodSpec{NodeName: "fixture", Containers: []corev1.Container{{Name: "edge-front",
					Ports: []corev1.ContainerPort{{Name: "health", ContainerPort: 7831, Protocol: corev1.ProtocolTCP}},
					LivenessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{
						Path: "/healthz", Port: intstr.FromString("health")}}},
				}}},
				Status: corev1.PodStatus{PodIP: "10.44.1.3", HostIP: "192.0.2.9", ContainerStatuses: ready("edge-front")},
			}
			worker := &corev1.Pod{
				Spec: corev1.PodSpec{NodeName: "fixture", Containers: []corev1.Container{{Name: "caddy",
					Ports: []corev1.ContainerPort{{Name: "https-slot", ContainerPort: 28443, HostPort: 28443, Protocol: corev1.ProtocolTCP}},
				}}},
				Status: corev1.PodStatus{HostIP: front.Status.HostIP, ContainerStatuses: ready("caddy")},
			}
			code := http.StatusOK
			live := struct {
				edgegroupfront.ActivationHealth
				Target string `json:"https_target"`
			}{edgegroupfront.ActivationHealth{Generation: current.FrontGeneration, ActiveSlot: current.Slot,
				BundleGeneration: current.BundleGeneration, WorkerSourceCommit: current.Source, WorkerImageDigest: current.ImageDigest,
				RouteAuthority: edgegroupfront.ActivationAuthority, Status: "ok"}, "192.0.2.9:28443"}
			switch tc.name {
			case "stale activation":
				live.Generation--
			case "foreign backend":
				live.Target = "192.0.2.10:28443"
			case "foreign port":
				live.Target = "192.0.2.9:18443"
			case "redirect":
				code = http.StatusFound
			case "outside Pod range":
				front.Status.PodIP = "10.45.1.3"
			case "host network":
				front.Spec.HostNetwork = true
			case "health contract missing":
				front.Spec.Containers[0].LivenessProbe = nil
			case "other physical node":
				worker.Spec.NodeName = "another"
			case "listener bound to another host":
				worker.Spec.Containers[0].Ports[0].HostIP = "192.0.2.10"
			case "Caddy not running":
				worker.Status.ContainerStatuses[0].State.Running = nil
			}
			raw, err := json.Marshal(live)
			if err != nil {
				t.Fatal(err)
			}
			body := string(raw)
			switch tc.name {
			case "duplicate health field":
				body = strings.TrimSuffix(body, "}") + `,"status":"ok"}`
			case "oversized health":
				body += strings.Repeat(" ", 8192)
			}
			calls := 0
			client := &http.Client{
				CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
				Transport: registryRoundTrip(func(req *http.Request) (*http.Response, error) {
					calls++
					if req.URL.String() != "http://10.44.1.3:7831/healthz" || req.Method != http.MethodGet ||
						req.Header.Get("Authorization") != "" || req.Body != nil {
						t.Fatalf("unexpected Front health request %s %s", req.Method, req.URL)
					}
					return &http.Response{StatusCode: code, Header: http.Header{"Location": {"/other"}}, Body: io.NopCloser(strings.NewReader(body))}, nil
				}),
			}
			networks := []netip.Prefix{netip.MustParsePrefix("10.44.0.0/16")}
			got := observeParticipationFront(t.Context(), client, networks, front, worker, current)
			wantCalls := 1
			if tc.noRequest {
				wantCalls = 0
			}
			if got != tc.want || calls != wantCalls {
				t.Fatalf("observed %q with %d calls, want %q with %d", got, calls, tc.want, wantCalls)
			}
		})
	}
}

func TestParticipationFrontObserverRequiresPrivateCIDRs(t *testing.T) {
	for _, value := range []string{"0.0.0.0/0", "10.0.0.0/7", "10.40.1.0/16", "127.0.0.0/8", "192.0.2.0/24", "fe80::/64", "fc00::/6"} {
		if _, err := NewParticipationFrontObserver([]netip.Prefix{netip.MustParsePrefix(value)}); err == nil {
			t.Errorf("accepted unsafe or noncanonical Pod CIDR %s", value)
		}
	}
	if _, err := NewParticipationFrontObserver([]netip.Prefix{netip.MustParsePrefix("10.44.0.0/16"), netip.MustParsePrefix("fd00:44::/64")}); err != nil {
		t.Fatal(err)
	}
}
