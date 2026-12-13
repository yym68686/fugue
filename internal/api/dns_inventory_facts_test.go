package api

import (
	"context"
	"fugue/internal/dnsfacts"
	"fugue/internal/model"
	"fugue/internal/routeprobe"
	"fugue/internal/testkit"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestDNSInventoryServingProjectionPreservesHistoryAndRechecksExpiry(t *testing.T) {
	now := time.Now().UTC()
	old := now.Add(-time.Hour)
	node := model.DNSNode{ID: "dns-a", EdgeGroupID: "group-a", Status: "healthy", Healthy: true, ServingGeneration: "stale", LKGGeneration: "stale", QueryCount: 45, QueryErrorCount: 2, CacheWriteErrors: 7, LastHeartbeatAt: &old}
	facts := platformDNSRuntimeFactsResponse{Ready: true, ReadyProbeIDs: []string{"probe"}, lkgGeneration: "verified-lkg", Backend: dnsRuntimeBackend{PodUID: "selected-pod"}, Snapshot: dnsfacts.Snapshot{NodeID: node.ID, EdgeGroupID: node.EdgeGroupID, ObservedAt: now.Add(-time.Second), CheckpointValidUntil: now.Add(time.Hour), Assignment: model.PlatformConsumerAssignment{ExpectedGeneration: "selected-generation"}, Facts: []dnsfacts.Probe{{ProbeID: "probe", Ready: true, Proof: routeprobe.Proof{ValidUntil: now.Add(time.Second)}}}}}
	facts.heartbeatValidUntil = now.Add(time.Minute)
	for _, tc := range []struct {
		name        string
		at          time.Time
		unavailable bool
		state       string
	}{{"ready", now, false, "ready"}, {"proof expired after read", now.Add(2 * time.Second), false, "not_ready"}, {"observation unavailable", now, true, "unknown"}, {"heartbeat expired after read", now.Add(2 * time.Minute), false, "unknown"}} {
		t.Run(tc.name, func(t *testing.T) {
			got := projectDNSInventoryServingFact(node, facts, tc.unavailable, tc.at)
			testkit.Requiref(t, !(got.ServingObservation.State != tc.state || got.Healthy != (tc.state == "ready") || got.QueryCount != node.QueryCount || got.QueryErrorCount != node.QueryErrorCount || got.CacheWriteErrors != node.CacheWriteErrors || got.LastHeartbeatAt != node.LastHeartbeatAt), "unexpected serving/history projection: %+v", got)
			testkit.Require(t, len(freshDNSNodes([]model.DNSNode{got}, now)) == 1, "enrolled member was removed because legacy inventory was stale")
			checks := []model.DNSDelegationNodeCheck{{ServingObservation: got.ServingObservation, CacheStatus: got.CacheStatus, DNSBundleVersion: got.DNSBundleVersion, CacheWriteErrors: got.CacheWriteErrors}}
			testkit.Require(t, dnsNodeCacheHealthyAll(checks) == (tc.state == "ready"), "historical counters overrode the selected cache readiness")
		})
	}
	testkit.Require(t, !(node.ServingGeneration != "stale" || node.ServingObservation != nil), "source inventory mutated")
}

func TestDNSInventoryUnenrolledNodesKeepExistingBehavior(t *testing.T) {
	st := newStoreTestDatabase(t, "")
	s := &Server{store: st}
	nodes := []model.DNSNode{{ID: "external-a", EdgeGroupID: "group-a", Status: "degraded", Healthy: false, LastError: "external-observation"}}
	got, err := s.dnsInventoryServingFacts(context.Background(), nodes)
	testkit.Require(t, !(err != nil || !reflect.DeepEqual(got, nodes)), "unenrolled inventory changed", got, err)
}

func TestDNSPreflightSelectedObservationMessagesDoNotInventCacheErrors(t *testing.T) {
	now := time.Now().UTC()
	old := now.Add(-time.Hour)
	base := model.DNSNode{ID: "dns-a", EdgeGroupID: "group-a", PublicIPv4: "192.0.2.10", Zone: "example.test", Status: model.EdgeHealthHealthy, Healthy: true, DNSBundleVersion: "generation-a", CacheStatus: "ready", LastSeenAt: &old}
	s := &Server{dnsDelegationProbe: func(context.Context, model.DNSNode, string, string) dnsDelegationProbeResult {
		return dnsDelegationProbeResult{UDP53Reachable: true, TCP53Reachable: true, ProbeAnswers: []string{base.PublicIPv4}}
	}}
	policies := map[string]model.ClusterNodePolicyStatus{base.ID: {Ready: true}}
	for _, tc := range []struct {
		name, state, cacheStatus, bundle, want string
		selected, healthy, pass                bool
		writes, loads                          uint64
	}{
		{name: "unknown with zero errors", selected: true, state: "unknown", cacheStatus: "unknown", want: "selected DNS backend observation is unavailable"},
		{name: "unknown with historical errors", selected: true, state: "unknown", cacheStatus: "unknown", writes: 7, loads: 3, want: "selected DNS backend observation is unavailable"},
		{name: "not ready with known cache", selected: true, state: "not_ready", cacheStatus: "ready", bundle: "generation-a", want: "selected DNS backend is not ready"},
		{name: "not ready with unknown cache", selected: true, state: "not_ready", cacheStatus: "unknown", bundle: "generation-a", want: "selected DNS cache readiness has not passed"},
		{name: "ready ignores historical errors", selected: true, state: "ready", cacheStatus: "ready", bundle: "generation-a", healthy: true, writes: 7, loads: 3, pass: true},
		{name: "ready but cache unavailable", selected: true, state: "ready", cacheStatus: "unknown", bundle: "generation-a", healthy: true, want: "selected DNS cache readiness has not passed"},
		{name: "invalid state stays closed", selected: true, state: "unexpected", cacheStatus: "ready", bundle: "generation-a", want: "selected DNS backend observation is unavailable"},
		{name: "legacy write error", cacheStatus: "ready", bundle: "generation-a", healthy: true, writes: 1, want: "cache has unrecovered write/load errors"},
		{name: "legacy recovered load errors", cacheStatus: "ready", bundle: "generation-a", healthy: true, loads: 3, pass: true},
		{name: "legacy unrecovered load errors", cacheStatus: "error", bundle: "generation-a", healthy: true, loads: 3, want: "cache has unrecovered write/load errors"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := base
			node.Healthy, node.CacheStatus, node.DNSBundleVersion = tc.healthy, tc.cacheStatus, tc.bundle
			node.CacheWriteErrors, node.CacheLoadErrors = tc.writes, tc.loads
			if tc.selected {
				node.ServingObservation = &model.DNSNodeServingObservation{Source: "selected_artifact_consumer", State: tc.state, EvaluatedAt: now}
			}
			got := s.buildDNSDelegationNodeCheck(context.Background(), node, dnsDelegationPreflightOptions{}, policies, nil)
			testkit.Requiref(t, !(got.Pass != tc.pass || !got.ProbePass || !got.NodeReady || got.CacheWriteErrors != tc.writes || got.CacheLoadErrors != tc.loads || got.LastSeenAt != &old), "diagnostic changed health gates or historical facts: %+v", got)
			testkit.Requiref(t, !(tc.want != "" && !strings.Contains(got.Message, tc.want)), "message %q does not explain %q", got.Message, tc.want)
			testkit.Requiref(t, !(tc.selected && (strings.Contains(got.Message, "unrecovered write/load errors") || strings.Contains(got.Message, "DNS heartbeat is not healthy"))), "selected observation misreported as legacy failure: %q", got.Message)
			testkit.Requiref(t, !(tc.pass && got.Message != ""), "healthy node has failure diagnostic: %q", got.Message)
		})
	}
}

func TestDNSInventorySnapshotRechecksFactsAndIsolatesViews(t *testing.T) {
	now := time.Now().UTC()
	nodes := []model.DNSNode{
		{ID: "alias", PhysicalNodeID: "node-a", EdgeGroupID: "group-a"},
		{ID: "node-b", EdgeGroupID: "group-b", Healthy: true, ServingGeneration: "obsolete"},
		{ID: "external", EdgeGroupID: "group-b", Healthy: true, ServingGeneration: "legacy"},
	}
	d := dnsInventorySnapshot{nodes: nodes, enrolled: map[string]bool{"node-a": true, "node-b": true}, reads: map[string]dnsInventoryFactRead{
		"node-a": {facts: platformDNSRuntimeFactsResponse{Ready: true, heartbeatValidUntil: now.Add(time.Minute), Snapshot: dnsfacts.Snapshot{
			NodeID: "node-a", EdgeGroupID: "group-a", CheckpointValidUntil: now.Add(time.Second), Assignment: model.PlatformConsumerAssignment{ExpectedGeneration: "fresh"},
		}}},
	}}
	selected := d.project(" GROUP-A ", now)
	if len(selected) != 1 || !selected[0].Healthy || selected[0].ServingGeneration != "fresh" {
		t.Fatalf("wrong scoped projection: %+v", selected)
	}
	selected[0].ServingObservation = nil
	selected[0].ID = "mutated"
	all := d.project("", now.Add(time.Second))
	if len(all) != 3 || all[0].ID != "alias" || all[0].Healthy || all[0].ServingObservation.State != "not_ready" {
		t.Fatal("discovery mutation or expired checkpoint leaked into admin evidence")
	}
	if all[1].Healthy || all[1].ServingGeneration != "" || all[1].ServingObservation.State != "unknown" {
		t.Fatal("missing receipt revived obsolete inventory health")
	}
	if !reflect.DeepEqual(all[2], nodes[2]) {
		t.Fatal("unenrolled node changed")
	}
}
