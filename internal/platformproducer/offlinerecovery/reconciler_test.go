package offlinerecovery

import (
	"testing"

	"fugue/internal/model"
	"fugue/internal/platformproducer"
)

func TestExternalObserverOnlyTakesCapacityTasks(t *testing.T) {
	const host = "probe.example.org"
	routes := []model.PlatformRoute{{Hostname: host, RoutePolicy: model.EdgeRoutePolicyEnabled}}
	holds := []platformproducer.OfflineEdge{
		{EdgeID: "capacity", Recovery: &platformproducer.OfflineEdgeRecoveryPolicy{
			Hostname: host,
			Capacity: &platformproducer.CapacityRecoveryPolicy{TrafficClass: "streaming"},
		}},
		{EdgeID: "route", Recovery: &platformproducer.OfflineEdgeRecoveryPolicy{Hostname: host}},
	}
	external, err := authorizedHolds(holds, routes, true)
	if err != nil || len(external) != 1 || external[0].EdgeID != "route" {
		t.Fatalf("API tasks with external observer = %+v, err = %v", external, err)
	}
	internal, err := authorizedHolds(holds, routes, false)
	if err != nil || len(internal) != 2 || internal[0].EdgeID != "capacity" || internal[1].EdgeID != "route" {
		t.Fatalf("API tasks after switching back = %+v, err = %v", internal, err)
	}
}
