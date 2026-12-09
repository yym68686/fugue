package diagnosticprobe

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"fugue/internal/livediagnostics"
	"fugue/internal/testkit"
)

func TestAuditAggregationKeepsCallerTimingAndCacheOptionsWithoutPayloads(t *testing.T) {
	var event auditEvent
	raw := `{"stage":"ResponseComplete","auditID":"id","verb":"list","user":{"username":"system:serviceaccount:ns:reader"},"userAgent":"client","objectRef":{"resource":"replicasets"},"responseStatus":{"code":200},"requestURI":"/apis/apps/v1/replicasets?resourceVersion=0&labelSelector=credential%3Dprivate-selector&token=private-token","requestReceivedTimestamp":"2026-01-01T00:00:00Z","stageTimestamp":"2026-01-01T00:00:00.250Z","requestObject":{"secret":"private-body"},"responseObject":{"data":"private-response"}}`
	testkit.NoErr(t, json.Unmarshal([]byte(raw), &event))
	groups := map[string]*auditGroup{}
	for i := 0; i < 2; i++ {
		testkit.Require(t, aggregateAuditEvent(groups, event), "aggregation rejected")
	}
	testkit.Require(t, len(groups) == 1, "duplicate group")
	for _, g := range groups {
		testkit.Requiref(t, !(g.Count != 2 || g.DurationMillis != 500 || g.MaxMillis != 250 || g.Options["resourceVersion=0"] != 2 || g.Options["labelSelector=present"] != 2), "incorrect aggregation: %+v", g)
	}
	output, _ := json.Marshal(groups)
	testkit.Requiref(t, !strings.Contains(string(output), "private-"), "audit payload leaked: %s", output)
}

func TestAuditObjectGroupingIsExplicitAndPreservesNamespaceIdentity(t *testing.T) {
	var event auditEvent
	event.Object.Resource = "clusters"
	event.Object.Name = "sample"
	aggregated := map[string]*auditGroup{}
	exact := map[string]*auditGroup{}
	for _, ns := range []string{"one", "two"} {
		event.Object.Namespace = ns
		aggregateAuditEvent(aggregated, event)
		aggregateAuditEvent(exact, event, true)
	}
	testkit.Require(t, !(len(aggregated) != 1 || len(exact) != 2), "incorrect object grouping")
	for _, g := range aggregated {
		testkit.Require(t, !(g.Namespace != "" || g.ObjectName != ""), "default unexpectedly exposed objects")
	}
	for _, g := range exact {
		testkit.Require(t, !(g.Namespace == "" || g.ObjectName != "sample"), "object identity omitted")
	}
}

func TestAuditReaderWindowDuplicateStagesAndMissingCoverage(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "var/log/audit")
	testkit.NoErr(t, os.MkdirAll(dir, 0700))
	now := time.Now().UTC()
	line := func(id, stage string, at time.Time) string {
		v := map[string]any{"auditID": id, "stage": stage, "stageTimestamp": at, "requestReceivedTimestamp": at.Add(-time.Second), "verb": "list", "objectRef": map[string]string{"resource": "configmaps"}, "responseStatus": map[string]int{"code": 200}}
		raw, _ := json.Marshal(v)
		return string(raw) + "\n"
	}
	data := line("old", "ResponseComplete", now.Add(-2*time.Minute)) + line("in-window", "RequestReceived", now.Add(-10*time.Second)) + strings.Repeat(line("in-window", "ResponseComplete", now.Add(-9*time.Second)), 2) + line("future", "ResponseComplete", now.Add(time.Hour))
	path := filepath.Join(dir, "audit.log")
	testkit.NoErr(t, os.WriteFile(path, []byte(data), 0600))
	req := livediagnostics.ProbeRequest{Target: livediagnostics.Target{Type: livediagnostics.TargetNodeProcess}}
	c := Collector{Path: "/var/log/audit/*.log", SinceSeconds: 60}
	v, err := hostKubernetesAuditAt(context.Background(), req, c, root)
	testkit.NoErr(t, err)
	partial, ok := v.(partialValue)
	testkit.Requiref(t, !(!ok || partial.Value.(map[string]any)["completed_requests"] != 1), "window or dedup incorrect: %+v", v)
	testkit.NoErr(t, os.WriteFile(path, []byte(line("recent", "ResponseComplete", now.Add(-time.Second))), 0600))
	v, err = hostKubernetesAuditAt(context.Background(), req, c, root)
	if _, ok := v.(partialValue); err != nil || !ok {
		t.Fatalf("partial history not marked: %v %v", v, err)
	}
}

func TestAuditPolicyExclusionsRemainVisibleWithoutExposingOtherYAML(t *testing.T) {
	root := t.TempDir()
	testkit.NoErr(t, os.MkdirAll(filepath.Join(root, "etc"), 0700))
	policy := "kind: Policy\nomitStages: [RequestReceived]\nrules:\n  - level: Metadata\n    verbs: [create, update, patch, delete]\n  - level: None\nsecret: fixture-private\n"
	testkit.NoErr(t, os.WriteFile(filepath.Join(root, "etc/policy.yaml"), []byte(policy), 0600))
	v, gap := auditPolicyEvidence(root, "/etc/policy.yaml")
	raw, _ := json.Marshal(v)
	testkit.Requiref(t, !(gap == "" || !strings.Contains(string(raw), "None") || strings.Contains(string(raw), "fixture-private")), "incorrect policy evidence: %s %s", raw, gap)
}
