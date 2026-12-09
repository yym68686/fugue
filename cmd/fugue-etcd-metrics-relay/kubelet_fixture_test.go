package main

import (
	"crypto/tls"
	"crypto/x509"
	"fugue/internal/testkit"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"strings"
	"testing"
	"time"
)

// The launcher creates disposable, unpublished K3s nodes and test-only
// credentials. This test never reads a kubeconfig or talks to a live cluster.
func TestDisposableK3sKubeletMetricsAuthorization(t *testing.T) {
	phase := os.Getenv("FUGUE_TEST_FIXTURE_KUBELET_PHASE")
	if phase == "" {
		t.Skip("run scripts/rehearse_kubelet_direct_metrics.sh")
	}
	mode := os.Getenv("FUGUE_TEST_FIXTURE_KUBELET_AUTH")
	testkit.Require(t, !(mode != "mtls" && mode != "token"), "requires a fixture authentication mode")
	ip, err := netip.ParseAddr(os.Getenv("FUGUE_TEST_FIXTURE_KUBELET_IP"))
	testkit.Require(t, !(err != nil || !ip.IsPrivate() || !ip.Is4()), "requires a private IPv4 fixture address")
	root, err := os.ReadFile("/fixture/server-ca.crt")
	roots := x509.NewCertPool()
	testkit.Require(t, !(err != nil || !roots.AppendCertsFromPEM(root)), "fixture server trust unavailable")
	type probe struct {
		client *http.Client
		token  string
	}
	newClient := func(identity string) probe {
		t.Helper()
		config := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}
		var token string
		if identity != "" && mode == "mtls" {
			pair, err := tls.LoadX509KeyPair("/fixture/"+identity+".crt", "/fixture/"+identity+".key")
			testkit.Require(t, err == nil, "fixture leaf unavailable")
			config.Certificates = []tls.Certificate{pair}
		}
		if identity != "" && mode == "token" {
			raw, err := os.ReadFile("/fixture/" + identity + ".token")
			token = strings.TrimSpace(string(raw))
			testkit.Require(t, !(err != nil || token == ""), "fixture token unavailable")
		}
		transport := &http.Transport{TLSClientConfig: config, DisableKeepAlives: true}
		t.Cleanup(transport.CloseIdleConnections)
		return probe{token: token, client: &http.Client{
			Transport: transport, Timeout: 7 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}}
	}
	warm, cold, anonymous := newClient("warm"), newClient("cold"), newClient("")
	base := "https://" + net.JoinHostPort(ip.String(), "10250")
	get := func(probe probe, path string) (int, string, error) {
		req, err := http.NewRequest(http.MethodGet, base+path, nil)
		if err != nil {
			return 0, "", err
		}
		if probe.token != "" {
			req.Header.Set("Authorization", "Bearer "+probe.token)
		}
		resp, err := probe.client.Do(req)
		if err != nil {
			return 0, "", err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return resp.StatusCode, "", nil
		}
		const sizeLimit = 8 << 20
		body, err := io.ReadAll(io.LimitReader(resp.Body, sizeLimit+1))
		testkit.Requiref(t, !(err == nil && len(body) > sizeLimit), "oversize metric response for %s", path)
		return resp.StatusCode, string(body), err
	}
	checkMetrics := func(client probe) {
		t.Helper()
		for path, family := range map[string]string{"/metrics": "kubelet_", "/metrics/cadvisor": "container_"} {
			code, body, err := get(client, path)
			testkit.Requiref(t, !(err != nil || code != http.StatusOK || !strings.Contains(body, "\n# TYPE "+family)), "%s did not deliver the expected metric family: HTTP=%d err=%v", path, code, err)
		}
	}
	checkRelay := func() {
		t.Helper()
		handler := kubeletMetricsHandler(warm.client, base, "/fixture/warm.token", controlCADvisorLimit, false)
		for path, family := range map[string]string{
			"/kubelet-metrics": "kubelet_", "/kubelet-cadvisor": "container_",
		} {
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
			testkit.Requiref(t, !(response.Code != http.StatusOK || !strings.Contains(response.Body.String(), "\n# TYPE "+family)), "direct relay %s did not deliver the expected metrics: HTTP=%d", path, response.Code)
		}
	}
	switch phase {
	case "before":
		for _, request := range []struct {
			client probe
			path   string
			status int
		}{
			{warm, "/pods", http.StatusForbidden},
			{warm, "/stats/summary", http.StatusForbidden},
			{anonymous, "/metrics", http.StatusUnauthorized},
		} {
			status, _, err := get(request.client, request.path)
			testkit.Requiref(t, !(err != nil || status != request.status), "%s: HTTP=%d want=%d err=%v", request.path, status, request.status, err)
		}
		checkMetrics(warm)
		if mode == "token" {
			checkRelay()
		}
	case "partition":
		start := time.Now()
		code, _, err := get(cold, "/metrics")
		if err == nil && code == http.StatusOK {
			t.Fatal("cold authorization unexpectedly succeeded during API partition")
		}
		for {
			checkMetrics(warm)
			if mode == "token" && time.Since(start) >= 30*time.Second && time.Since(start) < 33*time.Second {
				checkRelay()
			}
			if time.Since(start) >= time.Minute {
				break
			}
			time.Sleep(3 * time.Second)
		}
		// A materialized allow is not permanent. Retest after the
		// configured 75 second cache lifetime, including timer slack.
		if wait := 79*time.Second - time.Since(start); wait > 0 {
			time.Sleep(wait)
		}
		code, _, err = get(warm, "/metrics")
		if err == nil && code == http.StatusOK {
			t.Fatal("kubelet served metrics after cached authorization expired")
		}
		t.Logf("cached %s scrape survived 60 seconds and cold and expired authorizations failed closed", mode)
	case "recovered":
		checkMetrics(cold)
	default:
		t.Fatalf("unknown fixture phase %q", phase)
	}
}
