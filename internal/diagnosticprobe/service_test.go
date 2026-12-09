package diagnosticprobe

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"

	"fugue/internal/livediagnostics"
	"fugue/internal/testkit"
)

func TestServiceObservationUsesScopedDiscoveryAndRedactsSelectedFields(t *testing.T) {
	var address string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/namespaces/test-system/services/test-pipeline" {
			testkit.Check(t, r.Header.Get("Authorization") == "Bearer test-scope", "discovery lacks scoped identity")
			u, _ := url.Parse(address)
			port, _ := strconv.Atoi(u.Port())
			fmt.Fprintf(w, `{"spec":{"clusterIP":"127.0.0.1","ports":[{"name":"http","port":%d}]}}`, port)
			return
		}
		testkit.Checkf(t, !(r.URL.Path != "/status" || r.Header.Get("Authorization") != ""), "service received unexpected path or Kubernetes credentials: %s", r.URL.Path)
		fmt.Fprint(w, `{"pipeline":{"received":9007199254740993,"queue_depth":4},"password":"hidden","unselected":"private"}`)
	}))
	defer server.Close()
	address = server.URL
	k := &kubeReader{client: server.Client(), publicClient: server.Client(), base: address, token: "test-scope"}
	c := Collector{Service: &Service{Namespace: "test-system", Name: "test-pipeline", Port: "http"}, Path: "/status", Fields: []string{"pipeline", "password"}}
	value, err := k.serviceJSON(context.Background(), livediagnostics.ProbeRequest{}, c)
	testkit.NoErr(t, err)
	result := value.(map[string]any)
	testkit.Requiref(t, !(result["password"] != "[REDACTED]" || result["unselected"] != nil), "unselected or sensitive data escaped: %+v", result)
	testkit.Require(t, fmt.Sprint(result["pipeline"].(map[string]any)["received"]) == "9007199254740993", "service counters lost precision")
	for _, bad := range []string{"https://other.invalid/status", "//other.invalid/status", "/status?token=x"} {
		c.Path = bad
		if _, err := k.serviceJSON(context.Background(), livediagnostics.ProbeRequest{}, c); err == nil {
			t.Fatalf("unrestricted service URL accepted: %s", bad)
		}
	}
}
