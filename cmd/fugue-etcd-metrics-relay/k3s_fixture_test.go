package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fugue/internal/testkit"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestRealEtcdScrapeWithoutAPIAccess(t *testing.T) {
	if os.Getenv("FUGUE_TEST_DISPOSABLE_K3S_METRICS") != "1" {
		t.Skip("requires a disposable K3s server and separate Docker scraper")
	}
	ip, err := netip.ParseAddr(os.Getenv("FUGUE_TEST_METRICS_IP"))
	testkit.Require(t, !(err != nil || !ip.IsPrivate() || !ip.Is4()), "requires an explicitly named private fixture address")
	trust, err := os.ReadFile("/fixture/client/ca.crt")
	roots := x509.NewCertPool()
	testkit.Require(t, !(err != nil || !roots.AppendCertsFromPEM(trust)), "fixture CA unavailable")
	clientCert, err := tls.LoadX509KeyPair("/fixture/client/tls.crt", "/fixture/client/tls.key")
	testkit.NoErr(t, err)
	transport := &http.Transport{TLSClientConfig: &tls.Config{
		MinVersion: tls.VersionTLS13, ServerName: "relay.fixture.invalid",
		RootCAs: roots, Certificates: []tls.Certificate{clientCert},
	}}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 5 * time.Second}
	scrape := "https://" + net.JoinHostPort(ip.String(), "19443") + "/metrics"
	dialer := net.Dialer{Timeout: time.Second}
	api := net.JoinHostPort(ip.String(), "6443")
	mode := os.Getenv("FUGUE_TEST_METRICS_STAGE")
	testkit.Require(t, !(mode != "before" && mode != "partition"), "fixture stage must be before or partition")
	started := time.Now()
	reads, priorWAL := 0, float64(0)
	for {
		ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
		conn, dialErr := dialer.DialContext(ctx, "tcp", api)
		if conn != nil {
			_ = conn.Close()
		}
		if (dialErr == nil) != (mode == "before") {
			cancel()
			t.Fatalf("unexpected fixture API reachability in %s: %v", mode, dialErr)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, scrape, nil)
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
		_ = resp.Body.Close()
		cancel()
		testkit.Requiref(t, !(err != nil || resp.StatusCode != http.StatusOK || len(body) > maxBody || resp.Header.Get("Cache-Control") != "no-store"), "fresh etcd scrape failed: status=%d read=%v", resp.StatusCode, err)
		wal := metricValue(t, body, "etcd_disk_wal_fsync_duration_seconds_count")
		committed := metricValue(t, body, "etcd_server_proposals_committed_total")
		testkit.Require(t, !(wal <= 0 || wal < priorWAL || committed <= 0 || metricValue(t, body, "etcd_server_has_leader") != 1), "scrape did not contain live embedded etcd evidence")
		priorWAL = wal
		reads++
		if mode == "before" || time.Since(started) >= time.Minute {
			t.Logf("%s: %d fresh authenticated samples over %s", mode, reads, time.Since(started).Round(time.Second))
			return
		}
		timer := time.NewTimer(5 * time.Second)
		select {
		case <-timer.C:
		case <-t.Context().Done():
			timer.Stop()
			t.Fatal(t.Context().Err())
		}
	}
}

func metricValue(t *testing.T, body []byte, name string) float64 {
	t.Helper()
	for line := range strings.SplitSeq(string(body), "\n") {
		if sample, ok := strings.CutPrefix(line, name+" "); ok {
			value, err := strconv.ParseFloat(strings.TrimSpace(sample), 64)
			testkit.NoErr(t, err)
			return value
		}
	}
	t.Fatalf("missing etcd metric %s", name)
	return 0
}
