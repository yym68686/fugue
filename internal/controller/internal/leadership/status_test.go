package leadership

import (
	"fugue/internal/testkit"
	"testing"
	"time"
)

func TestStatusPublishesLeaseAndLoopWithoutErasingLastStart(t *testing.T) {
	var status Status
	testkit.Equal(t, status.Snapshot(), (Snapshot{}))
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.FixedZone("fixture", 3600))
	status.RecordLease(true, " controller-fixture ")
	status.RecordLoop(true, at)
	testkit.Equal(t, status.Snapshot(), (Snapshot{LoopRunning: true, LoopStartedAt: at.UTC(), LeaderActive: true, Identity: "controller-fixture"}))
	status.RecordLease(false, " controller-fixture ")
	status.RecordLoop(false, at.Add(time.Second))
	testkit.Equal(t, status.Snapshot(), (Snapshot{LoopStartedAt: at.UTC(), Identity: "controller-fixture"}))
}
