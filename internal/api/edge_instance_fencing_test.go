package api

import (
	"context"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestRouteInventoryConsumesOnlyCentrallyFencedActiveEpoch(t *testing.T) {
	t.Parallel()
	storeState, server, _, _, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	testkit.NoErr(t, testkit.Err2(storeState.UpdateEdgeHeartbeat(model.EdgeNode{ID: "edge-shared", EdgeGroupID: "edge-group-country-de", Status: model.EdgeHealthUnknown})), "create control identity")
	a := model.EdgeNodeInstance{
		EdgeID: "edge-shared", EdgeGroupID: "edge-group-country-de", Slot: model.EdgeSlotA,
		InstanceUID: "pod-a", ReleaseEpoch: "release-a",
		Node: model.EdgeNode{ID: "edge-shared", EdgeGroupID: "edge-group-country-de", Status: model.EdgeHealthHealthy, Healthy: true, RouteBundleVersion: "route-a", CaddyRouteCount: 2, TLSStatus: model.EdgeTLSStatusReady},
	}
	b := a
	b.Slot, b.InstanceUID, b.ReleaseEpoch = model.EdgeSlotB, "pod-b", "release-b"
	b.Node.RouteBundleVersion = "route-b"
	for _, instance := range []model.EdgeNodeInstance{a, a, b, b} {
		testkit.NoErr(t, testkit.Err(storeState.UpdateEdgeInstanceHeartbeat(instance)), "seed instance heartbeat")
	}
	activateExactEpochForAPITest(t, storeState, b)

	a.Node.Status, a.Node.Healthy = model.EdgeHealthUnhealthy, false
	for index := 0; index < 4; index++ {
		testkit.NoErr(t, testkit.Err(storeState.UpdateEdgeInstanceHeartbeat(a)), "late A heartbeat")
	}
	healthy, nodeIDs, _, _, err := server.edgeRouteGroupInventory(context.Background())
	mustNoErr(t, err)
	testkit.Requiref(t, !(!healthy["edge-group-country-de"] || len(nodeIDs["edge-group-country-de"]) != 1 || nodeIDs["edge-group-country-de"][0] != "edge-shared"), "inactive A polluted healthy B: healthy=%v node_ids=%v", healthy, nodeIDs)

	b.FailureClass = model.EdgeInstanceFailureSignatureInvalid
	testkit.NoErr(t, testkit.Err(storeState.UpdateEdgeInstanceHeartbeat(b)), "record active signature failure")
	healthy, _, _, _, err = server.edgeRouteGroupInventory(context.Background())
	mustNoErr(t, err)
	testkit.Requiref(t, !(healthy["edge-group-country-de"]), "active signature failure must be immediately unavailable: %v", healthy)
}

func TestRouteInventoryPreservesLegacyAuthorityBeforeActiveEpochCutover(t *testing.T) {
	t.Parallel()
	storeState, server, _, _, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	testkit.NoErr(t, testkit.Err2(storeState.UpdateEdgeHeartbeat(model.EdgeNode{ID: "edge-shared", EdgeGroupID: "edge-group-country-de", Status: model.EdgeHealthUnknown})), "create control identity")
	instance := model.EdgeNodeInstance{
		EdgeID: "edge-shared", EdgeGroupID: "edge-group-country-de", Slot: model.EdgeSlotB,
		InstanceUID: "pod-b", ReleaseEpoch: "release-b",
		Node: model.EdgeNode{ID: "edge-shared", EdgeGroupID: "edge-group-country-de", Status: model.EdgeHealthHealthy, Healthy: true, RouteBundleVersion: "route-b", CaddyRouteCount: 2},
	}
	for index := 0; index < 2; index++ {
		testkit.NoErr(t, testkit.Err(storeState.UpdateEdgeInstanceHeartbeat(instance)), "seed instance heartbeat")
	}
	healthy, nodeIDs, expected, minimum, err := server.edgeRouteGroupInventory(context.Background())
	mustNoErr(t, err)
	testkit.Requiref(t, !(healthy["edge-group-country-de"] || len(nodeIDs["edge-group-country-de"]) != 0 || expected["edge-group-country-de"] || minimum["edge-group-country-de"] != 0), "phase0 legacy authority drifted: healthy=%v node_ids=%v expected=%v minimum=%v", healthy, nodeIDs, expected, minimum)
}
