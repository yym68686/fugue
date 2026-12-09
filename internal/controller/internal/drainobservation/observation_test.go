package drainobservation

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"syscall"
	"testing"
	"time"

	"fugue/internal/drainprotocol"
	"fugue/internal/testkit"
)

// Keep transport fixtures readable while constructing the same observation call as Controller.
type observationClient struct {
	baseURL           string
	bearerToken       string
	client            *http.Client
	drainDirectClient *http.Client
}

func (c *observationClient) observeReleasePodDrain(ctx context.Context, namespace string, pod Pod) (drainprotocol.Snapshot, error) {
	return observe(ctx, c.client, c.drainDirectClient, c.baseURL, c.bearerToken, namespace, pod)
}

type drainEvidenceTransport func(*http.Request) (*http.Response, error)

func (f drainEvidenceTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestPodDrainProxyFailureRetainsSafeCauseAndBudget(t *testing.T) {
	for _, tc := range []struct {
		name, cause string
		err         error
		context     func() (context.Context, context.CancelFunc)
	}{
		{"canceled", "context_canceled", context.Canceled, func() (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			return ctx, cancel
		}},
		{"deadline", "context_deadline", context.DeadlineExceeded, func() (context.Context, context.CancelFunc) {
			return context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		}},
		{"refused", "connection_refused", &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}, nil},
		{"reset", "connection_reset", syscall.ECONNRESET, nil},
		{"eof", "eof", io.EOF, nil},
		{"unknown", "transport_error", errors.New("private server body bearer-secret"), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			if tc.context != nil {
				cancel()
				ctx, cancel = tc.context()
			}
			defer cancel()
			client := &observationClient{baseURL: "https://user:password@cluster.invalid", bearerToken: "bearer-secret",
				client: &http.Client{Transport: drainEvidenceTransport(func(*http.Request) (*http.Response, error) {
					return nil, tc.err
				})}}
			_, err := client.observeReleasePodDrain(ctx, "tenant-test", Pod{Name: "pod-test", Port: 19090, AppPorts: []int{8080}})
			testkit.Requiref(t, errors.Is(err, tc.err), "underlying cause lost: %v", err)
			for _, want := range []string{"cause=" + tc.cause, "stage=request", "namespace=\"tenant-test\"", "pod=\"pod-test\"", "elapsed_ms=", "budget_ms=", "remaining_ms=", "context="} {
				testkit.Checkf(t, strings.Contains(err.Error(), want), "missing %s in %v", want, err)
			}
			for _, secret := range []string{"password", "bearer-secret", "cluster.invalid", "nonce="} {
				testkit.Requiref(t, !strings.Contains(err.Error(), secret), "diagnostic exposed %q: %v", secret, err)
			}
		})
	}
}

type drainEvidenceBrokenBody struct{}

func (drainEvidenceBrokenBody) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }
func (drainEvidenceBrokenBody) Close() error             { return nil }

func TestPodDrainProxyBodyFailureRetainsSafeCause(t *testing.T) {
	client := &observationClient{baseURL: "https://cluster.invalid", client: &http.Client{Transport: drainEvidenceTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: drainEvidenceBrokenBody{}}, nil
	})}}
	_, err := client.observeReleasePodDrain(context.Background(), "tenant-test", Pod{Name: "pod-test", Port: 19090, AppPorts: []int{8080}})
	testkit.Requiref(t, !(!errors.Is(err, io.ErrUnexpectedEOF) || !strings.Contains(err.Error(), "stage=body") || !strings.Contains(err.Error(), "cause=unexpected_eof")), "body cause lost: %v", err)
}

func TestPodDrainObservationsRetainFailuresApartFromSuccessfulPolls(t *testing.T) {
	failure := podDrainObservation{Namespace: "tenant-observation", Pod: "pod-failed", StartedAt: time.Now(),
		FinishedAt: time.Now(), Stage: "request", Cause: "context_deadline", ActiveConnections: -1}
	recordPodDrainObservation(failure)
	for i := 0; i < 300; i++ {
		recordPodDrainObservation(podDrainObservation{Namespace: "tenant-observation", Pod: fmt.Sprintf("pod-%d", i),
			StartedAt: time.Now(), FinishedAt: time.Now(), Stage: "complete", ActiveConnections: 43})
	}
	raw, err := Snapshot(context.Background())
	testkit.NoErr(t, err)
	snapshot := raw.(map[string]any)
	latest := snapshot["latest"].([]podDrainObservation)
	failures := snapshot["recent_failures"].([]podDrainObservation)
	testkit.Requiref(t, !(len(latest) > 256 || len(failures) > 64), "unbounded evidence: latest=%d failures=%d", len(latest), len(failures))
	found := false
	for _, item := range failures {
		found = found || item.Pod == failure.Pod && item.Cause == failure.Cause && item.ActiveConnections == -1
	}
	testkit.Require(t, found, "successful polls displaced failure evidence")
	if _, err := json.Marshal(snapshot); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := Snapshot(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("snapshot ignored caller cancellation: %v", err)
	}
}

func TestPodDrainBusyObservationRemainsPositiveAndReadOnly(t *testing.T) {
	var requests int
	client := &observationClient{baseURL: "https://cluster.invalid", client: &http.Client{Transport: drainEvidenceTransport(func(r *http.Request) (*http.Response, error) {
		requests++
		testkit.Checkf(t, !(r.Method != http.MethodGet || !strings.Contains(r.URL.Path, "/proxy/drain/observe")), "unexpected mutating request: %s %s", r.Method, r.URL.Path)
		body := fmt.Sprintf(`{"api_version":"fugue.drain-observation/v1","nonce":%q,"pod":"pod-busy","namespace":"tenant-test","app_ports":[8080],"active_connections":43}`, r.URL.Query().Get("nonce"))
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
	})}}
	result, err := client.observeReleasePodDrain(context.Background(), "tenant-test", Pod{Name: "pod-busy", Port: 19090, AppPorts: []int{8080}})
	testkit.Requiref(t, !(err != nil || result.ActiveConnections == nil || *result.ActiveConnections != 43 || requests != 1), "busy observation changed behavior: %+v err=%v requests=%d", result, err, requests)
}

func TestPodDrainInvalidResponsesStayUnknownAndDoNotExposeBodies(t *testing.T) {
	for _, tc := range []struct {
		name, body, cause string
		status            int
	}{
		{"status", "private-response-body", "http_status", http.StatusForbidden},
		{"json", "private-response-body", "invalid_json", http.StatusOK},
		{"oversized", strings.Repeat("private-response-body", 300), "response_too_large", http.StatusOK},
		{"identity", `{"active_connections":0}`, "incomplete_receipt", http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &observationClient{baseURL: "https://cluster.invalid", client: &http.Client{Transport: drainEvidenceTransport(func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: tc.status, Body: io.NopCloser(strings.NewReader(tc.body))}, nil
			})}}
			_, err := client.observeReleasePodDrain(context.Background(), "tenant-test", Pod{Name: "pod-invalid", Port: 19090, AppPorts: []int{8080}})
			var failure *podDrainProxyError
			testkit.Requiref(t, !(!errors.As(err, &failure) || failure.observation.ActiveConnections != -1 || failure.observation.Cause != tc.cause), "invalid response became a drain proof: %v", err)
			testkit.Requiref(t, !strings.Contains(err.Error(), "private-response-body"), "response body leaked: %v", err)
		})
	}
}

func TestPodDrainFallsBackOnlyForKubernetesProxyConnectionFailure(t *testing.T) {
	const proxyStatus = `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"ServiceUnavailable","code":503,"message":"error trying to reach service: private proxy detail"}`
	for _, tc := range []struct {
		name        string
		status      int
		body        string
		changePod   func(*Pod)
		directNonce bool
		wantDirect  bool
		wantSuccess bool
	}{
		{name: "proxy unavailable", status: 503, body: proxyStatus, directNonce: true, wantDirect: true, wantSuccess: true},
		{name: "sidecar unavailable", status: 503, body: "socket observation unavailable"},
		{name: "proxy forbidden", status: 403, body: proxyStatus},
		{name: "public address", status: 503, body: proxyStatus, changePod: func(p *Pod) { p.IP = "192.0.2.10" }},
		{name: "host network", status: 503, body: proxyStatus, changePod: func(p *Pod) { p.HostNetwork = true }},
		{name: "unverified pod", status: 503, body: proxyStatus, changePod: func(p *Pod) { p.UID = "" }},
		{name: "invalid alternate receipt", status: 503, body: proxyStatus, wantDirect: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := Pod{Name: "pod", UID: "verified-pod-uid", IP: "10.1.0.2", Port: 19090, AppPorts: []int{8080}}
			if tc.changePod != nil {
				tc.changePod(&pod)
			}
			var direct bool
			var proxyNonce string
			client := &observationClient{
				baseURL: "https://cluster.invalid", bearerToken: "cluster-token",
				client: &http.Client{Transport: drainEvidenceTransport(func(r *http.Request) (*http.Response, error) {
					proxyNonce = r.URL.Query().Get("nonce")
					testkit.Check(t, r.Header.Get("Authorization") == "Bearer cluster-token", "Kubernetes proxy received no authentication")
					return &http.Response{StatusCode: tc.status, Body: io.NopCloser(strings.NewReader(tc.body))}, nil
				})},
				drainDirectClient: &http.Client{Transport: drainEvidenceTransport(func(r *http.Request) (*http.Response, error) {
					direct = true
					nonce := r.URL.Query().Get("nonce")
					testkit.Check(t, !(r.Method != http.MethodGet || r.URL.Host != "10.1.0.2:19090" || r.URL.Path != "/drain/observe" ||
						r.Header.Get("Authorization") != "" || nonce == "" || nonce == proxyNonce), "alternate request was not restricted to the verified Pod")
					if !tc.directNonce {
						nonce = proxyNonce
					}
					body := fmt.Sprintf(`{"api_version":"fugue.drain-observation/v1","nonce":%q,"pod":"pod","namespace":"tenant","app_ports":[8080],"active_connections":3}`, nonce)
					return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
				})},
			}
			result, err := client.observeReleasePodDrain(context.Background(), "tenant", pod)
			testkit.Requiref(t, !(direct != tc.wantDirect || (err == nil) != tc.wantSuccess), "direct=%t result=%+v err=%v", direct, result, err)
			testkit.Require(t, !(tc.wantSuccess && (result.ActiveConnections == nil || *result.ActiveConnections != 3)), "alternate transport discarded the observed active connections")
			testkit.Require(t, !(err != nil && strings.Contains(err.Error(), "private proxy detail")), "proxy response detail leaked into the error")
		})
	}
}
