package leadership

import (
	"testing"
	"time"
)

func TestStatusPublishesLeaseAndLoopWithoutErasingLastStart(t *testing.T) {
	var status Status
	if snapshot := status.Snapshot(); snapshot != (Snapshot{}) {
		t.Fatalf("new standby has unexpected status: %+v", snapshot)
	}
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.FixedZone("fixture", 3600))
	status.RecordLease(true, " controller-fixture ")
	status.RecordLoop(true, at)
	if snapshot := status.Snapshot(); snapshot != (Snapshot{LoopRunning: true, LoopStartedAt: at.UTC(), LeaderActive: true, Identity: "controller-fixture"}) {
		t.Fatalf("active status differs: %+v", snapshot)
	}
	status.RecordLease(false, " controller-fixture ")
	status.RecordLoop(false, at.Add(time.Second))
	if snapshot := status.Snapshot(); snapshot != (Snapshot{LoopStartedAt: at.UTC(), Identity: "controller-fixture"}) {
		t.Fatalf("standby forgot the last loop start or lease identity: %+v", snapshot)
	}
}
