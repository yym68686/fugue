package diagnosticprobe

import (
	"context"
	"fmt"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"
)

func TestLoopbackMetricsFixedReadAndMissingFamilies(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Check(t, !(r.URL.Path != "/metrics" || r.Method != "GET" || r.Header.Get("Authorization") != ""), "metrics read exceeded fixed scope")
		fmt.Fprint(w, "# TYPE work_seconds histogram\nwork_seconds_bucket{le=\"0.1\"} 3\nwork_seconds_sum 0.15\nwork_seconds_count 3\nother 9007199254740993\n")
	}))
	defer server.Close()
	u, _ := url.Parse(server.URL)
	port, _ := strconv.Atoi(u.Port())
	raw, err := LoopbackMetrics(context.Background(), port)
	testkit.NoErr(t, err)
	v, err := selectedMetrics(raw, []string{"work_seconds", "missing"}, port)
	testkit.NoErr(t, err)
	p, ok := v.(partialValue)
	testkit.Requiref(t, !(!ok || len(p.Gaps) != 1), "missing family not explicit: %+v", v)
	m := p.Value.(map[string]any)["metrics"].(map[string][]string)
	testkit.Require(t, !(len(m["work_seconds"]) != 3 || m["other"] != nil), "metric selection ignored")
	if _, err := selectedMetrics(raw, []string{"invalid/path"}, port); err == nil {
		t.Fatal("invalid metric family")
	}
	if _, err := LoopbackMetrics(context.Background(), 80); err == nil {
		t.Fatal("invalid port")
	}
}
