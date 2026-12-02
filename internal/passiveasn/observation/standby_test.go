package observation

import (
	"context"
	"errors"
	"net/netip"
	"testing"
	"time"

	"fugue/internal/dnsserver"
	"fugue/internal/edgequality"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
)

func TestStandbyInputCheckUsesOnlyVerifiedReads(t *testing.T) {
	now := time.Now().UTC()
	pass := Pass{
		SignedMappings: func(context.Context) ([]platformconfig.DNSClientPolicy, error) {
			return []platformconfig.DNSClientPolicy{{NodeID: "dns-a"}, {NodeID: "dns-b"}}, nil
		},
		Mapping: func() (func(netip.Prefix) uint32, time.Time) { return nil, time.Time{} },
		ListNodes: func(context.Context) ([]model.EdgeNode, error) {
			return []model.EdgeNode{
				{ID: "edge-a", Healthy: true, PublicIPv4: "192.0.2.1", RouteBundleVersion: "active", LastHeartbeatAt: &now},
				{ID: "edge-b", Healthy: true, Draining: true, PublicIPv4: "192.0.2.2", RouteBundleVersion: "active", LastHeartbeatAt: &now},
			}, nil
		},
		ReadFronts: func(_ context.Context, nodes []model.EdgeNode) []FrontRead {
			if len(nodes) != 1 || nodes[0].ID != "edge-a" {
				t.Fatalf("wrong eligible nodes: %+v", nodes)
			}
			return []FrontRead{{Node: "edge-a", Status: "ready", Identity: &edgequality.PassiveFrontIdentity{}}, {Node: "edge-a", Status: "ready", Identity: &edgequality.PassiveFrontIdentity{}}, {Node: "edge-b", Status: "ready", Identity: &edgequality.PassiveFrontIdentity{}}}
		},
		ReadDNS: func(_ context.Context, node string) (DNSRead, error) {
			if node == "dns-b" {
				return DNSRead{}, errors.New("unavailable")
			}
			return DNSRead{PodUID: "pod-a", Snapshot: dnsserver.DNSDecisionSnapshot{ProcessID: "process-a"}}, nil
		},
		WriteSamples: func(context.Context, []model.EdgeNetworkSample) (bool, error) {
			t.Fatal("standby called sample writer")
			return false, nil
		},
		UpdateCheckpoint: func(context.Context, func([]byte) ([]byte, error)) (bool, error) {
			t.Fatal("standby called checkpoint writer")
			return false, nil
		},
	}
	result, err := pass.CheckStandbyInputs(t.Context(), now)
	if err != nil || !result.Inventory || !result.Mappings || result.MappingReady || result.EligibleFronts != 1 || result.ReadyFronts != 1 || result.DNSNodes != 2 || result.ReadyDNS != 1 {
		t.Fatalf("unexpected standby result: %+v, %v", result, err)
	}
	pass.Mapping = func() (func(netip.Prefix) uint32, time.Time) {
		return func(netip.Prefix) uint32 { return 1 }, now.Add(-time.Hour)
	}
	result, err = pass.CheckStandbyInputs(t.Context(), now)
	if err != nil || !result.MappingReady {
		t.Fatalf("fresh RIS mapping not recorded: %+v, %v", result, err)
	}
	pass.ListNodes = func(context.Context) ([]model.EdgeNode, error) { return nil, errors.New("missing projection") }
	result, err = pass.CheckStandbyInputs(t.Context(), now)
	if err == nil || result.Inventory || result.ReadyFronts != 0 || result.ReadyDNS != 0 {
		t.Fatalf("missing inventory accepted: %+v, %v", result, err)
	}
}
