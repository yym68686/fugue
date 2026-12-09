package main

import (
	"context"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const pressureSome = "some avg10=85.54 avg60=83.47 avg300=83.60 total=4383724358733\n"
const pressureFull = "full avg10=0.00 avg60=0.00 avg300=0.00 total=0\n"

func pressureFixture(resource string) ([]byte, error) {
	if resource == "cpu" {
		return []byte(pressureSome), nil
	}
	return []byte(pressureSome + pressureFull), nil
}

func TestLinuxPressureUnitsAndRequiredRecords(t *testing.T) {
	body, err := renderLinuxPressure(pressureFixture)
	testkit.NoErr(t, err)
	for _, expected := range []string{
		`fugue_host_pressure_stall_seconds_total{resource="cpu",scope="some"} 4383724.358733`,
		`fugue_host_pressure_stall_ratio{resource="cpu",scope="some",window_seconds="10"} 0.855400`,
		`fugue_host_pressure_stall_ratio{resource="memory",scope="full",window_seconds="300"} 0.000000`,
	} {
		testkit.Checkf(t, strings.Contains(string(body), expected+"\n"), "missing %s", expected)
	}
	testkit.Require(t, !strings.Contains(string(body), `resource="cpu",scope="full"`), "invented a CPU full sample on an older kernel")
	for _, bad := range []string{"", pressureSome, pressureSome + pressureSome, strings.Repeat("x", 1025),
		strings.Replace(pressureSome, "85.54", "NaN", 1) + pressureFull,
		strings.Replace(pressureSome, "85.54", "101", 1) + pressureFull,
		strings.Replace(pressureSome, "4383724358733", "-1", 1) + pressureFull} {
		body, err := renderLinuxPressure(func(resource string) ([]byte, error) {
			if resource == "io" {
				return []byte(bad), nil
			}
			return pressureFixture(resource)
		})
		testkit.Checkf(t, !(err == nil || len(body) != 0), "accepted incomplete or invalid pressure report: %q", bad)
	}
}

func TestHostPressureIsSeparateFromBusyEtcdAndUsesExactRoute(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	entered := make(chan struct{}, 2)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		entered <- struct{}{}
		<-ctx.Done()
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer upstream.Close()
	defer cancel()
	relay := relayHandlerWithHostMetrics(upstream.URL, func() ([]byte, error) { return renderLinuxPressure(pressureFixture) })
	for i := 0; i < 2; i++ {
		go relay.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/metrics", nil))
	}
	for i := 0; i < 2; i++ {
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatal("did not exercise both busy etcd request slots")
		}
	}
	for _, request := range []struct {
		verb, path string
		want       int
	}{
		{"GET", "/metrics", 503}, {"GET", "/host-metrics", 200}, {"PUT", "/host-metrics", 405},
		{"GET", "/host-metrics?resource=../other", 404}, {"GET", "/%68ost-metrics", 404},
	} {
		w := httptest.NewRecorder()
		relay.ServeHTTP(w, httptest.NewRequest(request.verb, request.path, nil))
		testkit.Requiref(t, !(w.Code != request.want || (w.Code == 200 && (!strings.Contains(w.Body.String(), "fugue_host_pressure_stall_ratio") || w.Header().Get("Cache-Control") != "no-store"))), "%s %s got HTTP %d, want %d", request.verb, request.path, w.Code, request.want)
	}
}
