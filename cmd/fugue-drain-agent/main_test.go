package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"fugue/internal/drainprotocol"
	"fugue/internal/testkit"
)

func TestReadOnlyObservationPreservesPreStopLifecycle(t *testing.T) {
	path := writeTempFile(t, tcpFixture)
	srv := newTestServer(t, config{AppPorts: map[int]struct{}{8080: {}}, ProcTCPPath: path, ProcTCP6Path: path,
		PodName: "pod", Namespace: "tenant", FailClosed: true})
	mux := http.NewServeMux()
	srv.register(mux)
	for i := 0; i < 2; i++ {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/drain/observe?nonce="+strings.Repeat("a", 32), nil))
		var result drainprotocol.Snapshot
		if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil || rec.Code != http.StatusOK || result.APIVersion != drainprotocol.Version || result.ActiveConnections == nil || *result.ActiveConnections != 2 || result.Pod != "pod" || len(result.AppPorts) != 1 || result.AppPorts[0] != 8080 {
			t.Fatalf("invalid fresh observation: %s %v", rec.Body.String(), err)
		}
		testkit.Require(t, rec.Header().Get("Cache-Control") == "no-store", "observation may be cached")
	}
	select {
	case <-srv.drainStarted:
		t.Fatal("observation started termination")
	default:
	}
	select {
	case <-srv.drainCompleted:
		t.Fatal("observation completed termination")
	default:
	}
	testkit.Require(t, !(srv.metrics.PreStopRequests != 0 || srv.metrics.EarlyExitTotal != 0 || srv.metrics.ObserverErrors != 0), "observation changed prestop metrics")
	if outcome := srv.waitForDrainAfterSignal(context.Background(), time.Millisecond); outcome != "no_prestop_request" {
		t.Fatalf("termination was bypassed: %s", outcome)
	}
}

func TestReadOnlyObservationFailsClosed(t *testing.T) {
	srv := newTestServer(t, config{AppPorts: map[int]struct{}{8080: {}}, ProcTCPPath: "/missing/tcp", ProcTCP6Path: "/missing/tcp6", FailClosed: false})
	for _, tc := range []struct {
		method, nonce string
		want          int
	}{
		{http.MethodGet, strings.Repeat("b", 32), http.StatusServiceUnavailable},
		{http.MethodGet, "", http.StatusBadRequest},
		{http.MethodGet, strings.Repeat("z", 32), http.StatusBadRequest},
		{http.MethodPost, strings.Repeat("b", 32), http.StatusMethodNotAllowed},
	} {
		rec := httptest.NewRecorder()
		srv.handleObserve(rec, httptest.NewRequest(tc.method, "/drain/observe?nonce="+tc.nonce, nil))
		testkit.Requiref(t, rec.Code == tc.want, "got %d, want %d", rec.Code, tc.want)
	}
}

func TestTCPObservationRejectsIncompleteInput(t *testing.T) {
	for _, input := range []string{"", "\n", "sl invalid header st\n", "0: 0100007F:1F90 0100007F:C001 01\n"} {
		if _, err := parseTCPEntries(strings.NewReader(input)); err == nil {
			t.Fatalf("incomplete observation accepted: %q", input)
		}
	}
}

const tcpFixture = `  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode
   0: 0100007F:1F90 0100007F:C001 01 00000000:00000000 00:00000000 00000000     0        0 1 1 0000000000000000 20 4 30 10 -1
   1: 0100007F:1F91 0100007F:C002 0A 00000000:00000000 00:00000000 00000000     0        0 2 1 0000000000000000 20 4 30 10 -1
   2: 0100007F:1F92 0100007F:C003 06 00000000:00000000 00:00000000 00000000     0        0 3 1 0000000000000000 20 4 30 10 -1
   3: 0100007F:1F93 0100007F:C004 08 00000000:00000000 00:00000000 00000000     0        0 4 1 0000000000000000 20 4 30 10 -1
`

const tcp6Fixture = `  sl  local_address                         remote_address                        st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode
   0: 00000000000000000000000001000000:2328 00000000000000000000000001000000:C001 01 00000000:00000000 00:00000000 00000000     0        0 1 1 0000000000000000 20 4 30 10 -1
`

func TestParseTCPEntriesIPv4AndStates(t *testing.T) {
	entries, err := parseTCPEntries(strings.NewReader(tcpFixture))
	testkit.NoErrf(t, err, "parse tcp entries: %v", err)
	if len(entries) != 4 {
		t.Fatalf("expected 4 entries, got %d", len(entries))
	}
	if entries[0].LocalPort != 8080 || entries[0].State != tcpStateEstablished {
		t.Fatalf("unexpected first entry %+v", entries[0])
	}
	testkit.Require(t, tcpStateActive(entries[0].State), "ESTABLISHED should be active")
	testkit.Require(t, !tcpStateActive(entries[1].State), "LISTEN should not be active")
	testkit.Require(t, !tcpStateActive(entries[2].State), "TIME_WAIT should not be active")
	testkit.Require(t, tcpStateActive(entries[3].State), "CLOSE_WAIT should be active")
}

func TestParseTCPEntriesIPv6(t *testing.T) {
	entries, err := parseTCPEntries(strings.NewReader(tcp6Fixture))
	testkit.NoErrf(t, err, "parse tcp6 entries: %v", err)
	if len(entries) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(entries))
	}
	if entries[0].LocalPort != 9000 || entries[0].State != tcpStateEstablished {
		t.Fatalf("unexpected tcp6 entry %+v", entries[0])
	}
}

func TestServerObserveFiltersPortsAndActiveStates(t *testing.T) {
	tcpPath := writeTempFile(t, tcpFixture)
	tcp6Path := writeTempFile(t, tcp6Fixture)
	srv := newTestServer(t, config{
		AppPorts:     map[int]struct{}{8080: {}, 8083: {}, 9000: {}},
		ProcTCPPath:  tcpPath,
		ProcTCP6Path: tcp6Path,
		Timeout:      time.Second,
		QuietPeriod:  time.Millisecond,
		PollInterval: time.Millisecond,
		FailClosed:   true,
	})
	observed, err := srv.observe()
	testkit.NoErrf(t, err, "observe: %v", err)
	testkit.Requiref(t, observed.Active == 3, "expected 3 active connections, got %+v", observed)
	testkit.Requiref(t, !(observed.States["ESTABLISHED"] != 2 || observed.States["CLOSE_WAIT"] != 1), "unexpected states %+v", observed.States)
}

func TestDrainIdleFastExitAfterQuietPeriod(t *testing.T) {
	tcpPath := writeTempFile(t, "  sl  local_address rem_address   st\n")
	srv := newTestServer(t, config{
		AppPorts:     map[int]struct{}{8080: {}},
		ProcTCPPath:  tcpPath,
		ProcTCP6Path: tcpPath,
		Timeout:      time.Second,
		QuietPeriod:  2 * time.Millisecond,
		PollInterval: time.Millisecond,
		FailClosed:   true,
	})
	result := srv.drain(context.Background())
	testkit.Requiref(t, result.Reason == "idle", "expected idle result, got %+v", result)
	testkit.Requiref(t, result.ActiveConnections == 0, "expected zero active connections, got %+v", result)
}

func TestDrainActiveToIdle(t *testing.T) {
	active := "  sl  local_address rem_address   st\n   0: 0100007F:1F90 0100007F:C001 01 00000000:00000000 00:00000000 00000000 0 0 1\n"
	idle := "  sl  local_address rem_address   st\n"
	path := writeTempFile(t, active)
	srv := newTestServer(t, config{
		AppPorts:     map[int]struct{}{8080: {}},
		ProcTCPPath:  path,
		ProcTCP6Path: path,
		Timeout:      time.Second,
		QuietPeriod:  time.Millisecond,
		PollInterval: time.Millisecond,
		FailClosed:   true,
	})
	calls := 0
	srv.sleep = func(ctx context.Context, d time.Duration) error {
		calls++
		if calls == 1 {
			if err := osWriteFile(path, idle); err != nil {
				t.Fatalf("write idle fixture: %v", err)
			}
		}
		return nil
	}
	result := srv.drain(context.Background())
	testkit.Requiref(t, !(result.Reason != "idle" || result.MaxActive == 0), "expected active-to-idle result, got %+v", result)
}

func TestDrainTimeout(t *testing.T) {
	active := "  sl  local_address rem_address   st\n   0: 0100007F:1F90 0100007F:C001 01 00000000:00000000 00:00000000 00000000 0 0 1\n"
	path := writeTempFile(t, active)
	srv := newTestServer(t, config{
		AppPorts:     map[int]struct{}{8080: {}},
		ProcTCPPath:  path,
		ProcTCP6Path: path,
		Timeout:      time.Millisecond,
		QuietPeriod:  time.Hour,
		PollInterval: time.Millisecond,
		FailClosed:   true,
	})
	start := time.Unix(0, 0)
	now := start
	srv.now = func() time.Time { return now }
	srv.sleep = func(context.Context, time.Duration) error {
		now = now.Add(2 * time.Millisecond)
		return nil
	}
	result := srv.drain(context.Background())
	testkit.Requiref(t, result.Reason == "timeout", "expected timeout, got %+v", result)
}

func TestDrainRestartsQuietPeriodAfterObserverError(t *testing.T) {
	const idle = "  sl  local_address rem_address   st\n"
	for _, tc := range []struct {
		name     string
		timeout  time.Duration
		want     string
		waitedMS int64
	}{
		{"recovery", 10 * time.Second, "idle", 4000},
		{"deadline before fresh quiet period", 3 * time.Second, "timeout", 3000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ipv4 := writeTempFile(t, idle)
			ipv6 := writeTempFile(t, idle)
			srv := newTestServer(t, config{
				AppPorts:     map[int]struct{}{8080: {}},
				ProcTCPPath:  ipv4,
				ProcTCP6Path: ipv6,
				Timeout:      tc.timeout,
				QuietPeriod:  2 * time.Second,
				PollInterval: time.Second,
				FailClosed:   true,
			})
			start := time.Unix(0, 0)
			now := start
			srv.now = func() time.Time { return now }
			srv.sleep = func(context.Context, time.Duration) error {
				now = now.Add(time.Second)
				content := idle
				if now.Sub(start) == time.Second {
					content = ""
				}
				if err := osWriteFile(ipv6, content); err != nil {
					t.Fatalf("write TCP fixture: %v", err)
				}
				return nil
			}
			result := srv.drain(context.Background())
			testkit.Requiref(t, !(result.Reason != tc.want || result.WaitedMS != tc.waitedMS || result.ObserverErrors != 1), "want %s after %d ms with one observation error, got %+v", tc.want, tc.waitedMS, result)
		})
	}
}

func TestDrainSampleLogsAreThrottledButCompleteIsAlwaysLogged(t *testing.T) {
	active := "  sl  local_address rem_address   st\n   0: 0100007F:1F90 0100007F:C001 01 00000000:00000000 00:00000000 00000000 0 0 1\n"
	path := writeTempFile(t, active)
	var logs bytes.Buffer
	srv := newServer(config{
		AppPorts:     map[int]struct{}{8080: {}},
		ProcTCPPath:  path,
		ProcTCP6Path: path,
		Timeout:      time.Second,
		QuietPeriod:  time.Hour,
		PollInterval: 100 * time.Millisecond,
		SampleLog:    2 * time.Second,
		FailClosed:   true,
	}, log.New(&logs, "", 0))
	start := time.Unix(0, 0)
	now := start
	srv.now = func() time.Time { return now }
	srv.sleep = func(context.Context, time.Duration) error {
		now = now.Add(100 * time.Millisecond)
		return nil
	}

	result := srv.drain(context.Background())
	testkit.Requiref(t, result.Reason == "timeout", "expected timeout, got %+v", result)
	output := logs.String()
	if count := strings.Count(output, "fugue_drain_sample"); count != 1 {
		t.Fatalf("expected one throttled sample log, got %d in\n%s", count, output)
	}
	testkit.Requiref(t, !(!strings.Contains(output, "fugue_drain_complete reason=timeout") || !strings.Contains(output, "final_tcp_states=ESTABLISHED:2")), "missing complete log in\n%s", output)
}

func TestDrainWritesTerminationLog(t *testing.T) {
	tcpPath := writeTempFile(t, "  sl  local_address rem_address   st\n")
	terminationLog := t.TempDir() + "/termination-log"
	srv := newTestServer(t, config{
		AppPorts:           map[int]struct{}{8080: {}},
		ProcTCPPath:        tcpPath,
		ProcTCP6Path:       tcpPath,
		TerminationLogPath: terminationLog,
		PodName:            "demo-abc",
		Namespace:          "tenant-demo",
	})

	result := srv.drain(context.Background())
	testkit.Requiref(t, result.Reason == "idle", "expected idle result, got %+v", result)
	payload, err := os.ReadFile(terminationLog)
	testkit.NoErrf(t, err, "read termination log: %v", err)
	var message drainTerminationMessage
	if err := json.Unmarshal(bytes.TrimSpace(payload), &message); err != nil {
		t.Fatalf("decode termination log: %v body=%s", err, payload)
	}
	testkit.Requiref(t, !(message.Component != componentName || message.Pod != "demo-abc" || message.Namespace != "tenant-demo"), "unexpected termination metadata: %+v", message)
	testkit.Requiref(t, !(message.Result.Reason != "idle" || message.Result.ActiveConnections != 0), "unexpected termination result: %+v", message.Result)
}

func TestDrainRecordsKubernetesEvent(t *testing.T) {
	tcpPath := writeTempFile(t, "  sl  local_address rem_address   st\n")
	tokenPath := writeTempFile(t, "test-token")
	requests := 0
	var eventPayload map[string]any
	kube := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		if r.Method != http.MethodPost || r.URL.Path != "/api/v1/namespaces/tenant-demo/events" {
			t.Fatalf("unexpected event request %s %s", r.Method, r.URL.String())
		}
		if got := r.Header.Get("Authorization"); got != "Bearer test-token" {
			t.Fatalf("unexpected authorization header %q", got)
		}
		if err := json.NewDecoder(r.Body).Decode(&eventPayload); err != nil {
			t.Fatalf("decode event payload: %v", err)
		}
		w.WriteHeader(http.StatusCreated)
	}))
	defer kube.Close()

	srv := newTestServer(t, config{
		AppPorts:                map[int]struct{}{8080: {}},
		ProcTCPPath:             tcpPath,
		ProcTCP6Path:            tcpPath,
		PodName:                 "demo-abc",
		Namespace:               "tenant-demo",
		KubernetesEventEnabled:  true,
		KubernetesAPIURL:        kube.URL,
		ServiceAccountTokenPath: tokenPath,
		KubernetesEventTimeout:  time.Second,
	})
	result := srv.drain(context.Background())
	testkit.Requiref(t, result.Reason == "idle", "expected idle result, got %+v", result)
	testkit.Requiref(t, requests == 1, "expected one event request, got %d", requests)
	if got := eventPayload["reason"]; got != "idle" {
		t.Fatalf("expected event reason idle, got %#v", got)
	}
	if got := eventPayload["message"]; !strings.Contains(fmt.Sprint(got), "reason=idle waited_ms=") || !strings.Contains(fmt.Sprint(got), "active_connections=0") || !strings.Contains(fmt.Sprint(got), "max_active_connections=0") || !strings.Contains(fmt.Sprint(got), "final_tcp_states=none") {
		t.Fatalf("unexpected event message %#v", got)
	}
	involved := eventPayload["involvedObject"].(map[string]any)
	testkit.Requiref(t, !(involved["kind"] != "Pod" || involved["name"] != "demo-abc" || involved["namespace"] != "tenant-demo"), "unexpected involved object %#v", involved)
}

func TestDrainObserverErrorFailClosed(t *testing.T) {
	srv := newTestServer(t, config{
		AppPorts:     map[int]struct{}{8080: {}},
		ProcTCPPath:  "/path/does/not/exist",
		ProcTCP6Path: "/path/does/not/exist6",
		Timeout:      time.Millisecond,
		QuietPeriod:  time.Millisecond,
		PollInterval: time.Millisecond,
		FailClosed:   true,
	})
	start := time.Unix(0, 0)
	now := start
	srv.now = func() time.Time { return now }
	srv.sleep = func(context.Context, time.Duration) error {
		now = now.Add(2 * time.Millisecond)
		return nil
	}
	result := srv.drain(context.Background())
	testkit.Requiref(t, !(result.Reason != "timeout" || result.ObserverErrors != 2 || result.ActiveConnections != -1 || result.finalTCPStates != "unobserved"), "expected fail-closed timeout with observer errors, got %+v", result)
}

func TestMetricsOutput(t *testing.T) {
	srv := newTestServer(t, config{AppPorts: map[int]struct{}{8080: {}}, Timeout: time.Second, QuietPeriod: time.Millisecond, PollInterval: time.Millisecond})
	srv.metrics.Active = 2
	srv.metrics.PreStopRequests = 3
	rw := httptest.NewRecorder()
	srv.handleMetrics(rw, nil)
	out := rw.Body.String()
	for _, want := range []string{"fugue_app_drain_active_connections 2", "fugue_app_drain_prestop_requests_total 3"} {
		testkit.Requiref(t, strings.Contains(out, want), "metrics missing %q in\n%s", want, out)
	}
}

func TestPreStopResponseClosesConnection(t *testing.T) {
	tcpPath := writeTempFile(t, "  sl  local_address rem_address   st\n")
	srv := newTestServer(t, config{
		AppPorts:     map[int]struct{}{8080: {}},
		ProcTCPPath:  tcpPath,
		ProcTCP6Path: tcpPath,
		Timeout:      time.Second,
		QuietPeriod:  time.Millisecond,
		PollInterval: time.Millisecond,
		FailClosed:   true,
	})
	rw := httptest.NewRecorder()
	srv.handlePreStop(rw, httptest.NewRequest("GET", "/drain/prestop", nil))
	if got := rw.Header().Get("Connection"); got != "close" {
		t.Fatalf("expected Connection: close, got %q", got)
	}
	if got := rw.Header().Get("Content-Length"); got != strconv.Itoa(rw.Body.Len()) {
		t.Fatalf("expected Content-Length %d, got %q", rw.Body.Len(), got)
	}
	var result drainResult
	if err := json.Unmarshal(rw.Body.Bytes(), &result); err != nil {
		t.Fatalf("preStop response is not JSON: %v", err)
	}
	testkit.Requiref(t, result.Reason == "idle", "expected idle response, got %+v", result)
}

func TestTerminationSignalWaitsForLatePreStopDrain(t *testing.T) {
	srv := newTestServer(t, config{AppPorts: map[int]struct{}{8080: {}}})
	done := make(chan string, 1)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	go func() {
		done <- srv.waitForDrainAfterSignal(ctx, 100*time.Millisecond)
	}()

	select {
	case outcome := <-done:
		t.Fatalf("signal wait returned before preStop started: %s", outcome)
	case <-time.After(10 * time.Millisecond):
	}

	srv.markDrainStarted()

	select {
	case outcome := <-done:
		t.Fatalf("signal wait returned before preStop completed: %s", outcome)
	case <-time.After(10 * time.Millisecond):
	}

	srv.markDrainCompleted()

	select {
	case outcome := <-done:
		if outcome != "drain_complete" {
			t.Fatalf("expected drain_complete, got %s", outcome)
		}
	case <-time.After(time.Second):
		t.Fatal("signal wait did not return after preStop completed")
	}
}

func TestTerminationSignalWithoutPreStopDoesNotHangForever(t *testing.T) {
	srv := newTestServer(t, config{AppPorts: map[int]struct{}{8080: {}}})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	outcome := srv.waitForDrainAfterSignal(ctx, time.Millisecond)
	testkit.Requiref(t, outcome == "no_prestop_request", "expected no_prestop_request, got %s", outcome)
}

func writeTempFile(t *testing.T, content string) string {
	t.Helper()
	path := t.TempDir() + "/tcp"
	if err := osWriteFile(path, content); err != nil {
		t.Fatalf("write temp file: %v", err)
	}
	return path
}

func osWriteFile(path string, content string) error {
	return os.WriteFile(path, []byte(content), 0o600)
}

func newTestServer(t *testing.T, cfg config) *server {
	t.Helper()
	if cfg.Timeout == 0 {
		cfg.Timeout = time.Second
	}
	if cfg.QuietPeriod == 0 {
		cfg.QuietPeriod = time.Millisecond
	}
	if cfg.PollInterval == 0 {
		cfg.PollInterval = time.Millisecond
	}
	return newServer(cfg, nil)
}
