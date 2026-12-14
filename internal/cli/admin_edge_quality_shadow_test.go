package cli

import (
	"bytes"
	"encoding/json"
	"fugue/internal/edgequality"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func TestPhysicalQualityReplayIsOffline(t *testing.T) {
	t.Setenv("FUGUE_CONFIG_DIR", t.TempDir())
	t.Setenv("FUGUE_CLI_UPDATE_CHECK", "on")
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) { calls.Add(1); writer.WriteHeader(401) }))
	defer server.Close()
	receipt, err := edgequality.Capture(edgequality.Snapshot{Schema: edgequality.Schema, CapturedAt: time.Now().UTC(), Hostname: "app.example.test", TrafficClass: "streaming", Scope: "global", Policy: edgequality.DefaultShadowPolicy(), Candidates: []edgequality.Candidate{}, Observations: []edgequality.Observation{}, Blockers: []string{}})
	mustNoErr(t, err)
	raw, _ := json.Marshal(receipt)
	filename := filepath.Join(t.TempDir(), "receipt.json")
	mustNoErr(t, os.WriteFile(filename, raw, 0600))
	var stdout, stderr bytes.Buffer
	err = runWithStreams([]string{"--base-url", server.URL, "--token", "invalid", "admin", "edge", "quality-shadow", "replay", filename}, &stdout, &stderr)
	testkit.Require(t, !(err != nil || calls.Load() != 0 || !bytes.Contains(stdout.Bytes(), []byte(`"matched": true`))), err, calls.Load(), stdout.String())
}

func TestPhysicalQualityCaptureOutputPreservesEmbeddedReceiptIntegrity(t *testing.T) {
	t.Setenv("FUGUE_CONFIG_DIR", t.TempDir())
	t.Setenv("FUGUE_CLI_UPDATE_CHECK", "off")
	actual := cliDNSDecisionFixture(t)
	rawActual := testkit.Must(json.Marshal(actual))(t)
	receipt := testkit.Must(edgequality.Capture(edgequality.Snapshot{Schema: edgequality.Schema, CapturedAt: actual.ObservedAt, Hostname: "app.example.test", TrafficClass: "streaming", Scope: "global", Policy: edgequality.DefaultShadowPolicy(), ActualDNSReceipt: rawActual}))(t)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		testkit.Check(t, !(request.Method != http.MethodGet || request.URL.Query().Get("dns_node_id") != "dns-test"), "capture did not request exact DNS backend")
		testkit.CheckNoErr(t, json.NewEncoder(writer).Encode(receipt))
	}))
	defer server.Close()
	var stdout, stderr bytes.Buffer
	testkit.NoErr(t, runWithStreams([]string{"--base-url", server.URL, "--token", "test", "admin", "edge", "quality-shadow", "capture", "app.example.test", "--traffic-class", "streaming", "--dns-node-id", "dns-test", "--json"}, &stdout, &stderr))
	var exported edgequality.Receipt
	mustNoErr(t, json.Unmarshal(stdout.Bytes(), &exported))
	testkit.NoErr(t, testkit.Err(edgequality.Replay(exported)), "CLI reordered embedded JSON and broke its integrity")
}

func TestQualityShadowExactPathAndOfflineBuckets(t *testing.T) {
	t.Setenv("FUGUE_CONFIG_DIR", t.TempDir())
	t.Setenv("FUGUE_CLI_UPDATE_CHECK", "off")
	receipt := testkit.Must(edgequality.Capture(edgequality.Snapshot{Schema: edgequality.Schema, CapturedAt: time.Now().UTC(), Hostname: "app.example.test", TrafficClass: "streaming", Scope: "global", PathPrefix: "/reports", Policy: edgequality.DefaultPairedContinuityPolicy()}))(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Query().Get("path_prefix") != "/reports" {
			t.Error("wrong service", r.URL)
		}
		testkit.CheckNoErr(t, json.NewEncoder(w).Encode(receipt))
	}))
	defer server.Close()
	out, _ := mustRunCLI(t, "--base-url", server.URL, "--token", "test", "admin", "edge", "quality-shadow", "capture", "app.example.test", "--traffic-class", "streaming", "--path-prefix", "/reports", "--json")
	server.Close()
	path := filepath.Join(t.TempDir(), "snapshot.json")
	mustNoErr(t, os.WriteFile(path, []byte(out), 0600))
	output, _ := mustRunCLI(t, "--base-url", server.URL, "admin", "edge", "quality-shadow", "replay", path, "--buckets", "--json")
	var explanation struct {
		Matched bool               `json:"matched"`
		Result  edgequality.Result `json:"result"`
		Buckets []qualityBucket    `json:"buckets"`
	}
	mustNoErr(t, json.Unmarshal([]byte(output), &explanation))
	if !explanation.Matched || len(explanation.Result.Blockers) == 0 || explanation.Buckets == nil || len(explanation.Buckets) != 0 {
		t.Fatal("incomplete evidence invented a comparison", output)
	}
	original, _ := mustRunCLI(t, "--base-url", server.URL, "admin", "edge", "quality-shadow", "replay", path, "--json")
	var fields map[string]json.RawMessage
	mustNoErr(t, json.Unmarshal([]byte(original), &fields))
	if len(fields) != 2 || string(fields["matched"]) != "true" || fields["result"] == nil {
		t.Fatal("default replay output changed", original)
	}
}

func TestQualityBucketsOnlyClassifiesVerifiedWindowsPerComparison(t *testing.T) {
	end := time.Date(2026, 8, 1, 12, 15, 0, 0, time.UTC)
	p := edgequality.Policy{BucketSeconds: 300, RequiredBuckets: 3}
	comparisons := []edgequality.NetworkComparison{
		{IncumbentEdgeID: "a", EdgeID: "b", Cohort: "one", SustainedBuckets: 1},
		{IncumbentEdgeID: "a", EdgeID: "c", Cohort: "two", SustainedBuckets: 3},
		{IncumbentEdgeID: "a", EdgeID: "b", Cohort: "other", SustainedBuckets: 0},
	}
	want := []string{"passed", "failed", "not_evaluated", "passed", "passed", "passed", "failed", "not_evaluated", "not_evaluated"}
	for _, at := range []time.Time{end, end.Add(5*time.Minute - time.Nanosecond)} {
		rows := qualityBuckets(at, p, comparisons)
		if len(rows) != len(want) {
			t.Fatalf("got %d windows", len(rows))
		}
		for i, r := range rows {
			c := comparisons[i/3]
			until := end.Add(-time.Duration(i%3) * 5 * time.Minute)
			if r.State != want[i] || r.Incumbent != c.IncumbentEdgeID || r.Challenger != c.EdgeID || r.Cohort != c.Cohort || !r.End.Equal(until) || !r.Start.Equal(until.Add(-5*time.Minute)) {
				t.Fatalf("wrong comparison window %d: %+v", i, r)
			}
		}
	}
}
