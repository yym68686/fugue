package imagecacheprune

import (
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestCompletedInventoryMustCoverThisObservation(t *testing.T) {
	observed := time.Date(2026, 1, 2, 3, 4, 0, 0, time.UTC)
	later, earlier := observed.Add(time.Minute), observed.Add(-time.Minute)
	report := model.NodeUpdateTask{Type: model.NodeUpdateTaskTypeReportImageCache, CreatedAt: earlier, CompletedAt: &later}
	old := report
	old.CompletedAt = &earlier
	dryRun := report
	dryRun.Type = model.NodeUpdateTaskTypePruneImageCache
	dryRun.Payload = map[string]string{"allow_delete": "false", "dry_run": "true"}
	incomplete := report
	incomplete.CompletedAt = nil
	testkit.Require(t, !HasCompletedInventory(observed, []model.NodeUpdateTask{old, dryRun, incomplete}), "old, dry-run or partial tasks cannot confirm a new inventory")
	testkit.Require(t, HasCompletedInventory(observed, []model.NodeUpdateTask{old, report}), "the completed report covering the observation should confirm it")
}

func TestAutomaticDeleteRequiresPositiveRemovalEvidence(t *testing.T) {
	t.Parallel()

	for _, reason := range []string{"missing_control_plane_image", "lost_image"} {
		plan := model.ImageCachePrunePlan{Candidates: []model.ImageCachePruneCandidate{{Reason: reason}}}
		if unsafe := UnsafeDeleteReason(plan); unsafe == "" {
			t.Fatalf("reason %q unexpectedly authorized automatic deletion", reason)
		}
	}
	for _, reason := range []string{"deleted_image_generation", "stale_replica", "excess_replica"} {
		plan := model.ImageCachePrunePlan{Candidates: []model.ImageCachePruneCandidate{{Reason: reason}}}
		if unsafe := UnsafeDeleteReason(plan); unsafe != "" {
			t.Fatalf("explicit removal reason %q was rejected as %q", reason, unsafe)
		}
	}
	mixed := DeleteCandidates([]model.ImageCachePruneCandidate{
		{Reason: "missing_control_plane_image", Target: "unsafe"},
		{Reason: "deleted_image_generation", Target: "safe"},
	})
	testkit.Requiref(t, !(len(mixed) != 1 || mixed[0].Target != "safe"), "automatic delete filter did not preserve only the authorized target: %+v", mixed)
}

func TestNodePressureUsesAvailableCapacity(t *testing.T) {
	t.Parallel()

	node := model.ImageCacheNodeInventory{
		FilesystemTotalBytes:  1_000,
		FilesystemFreeBytes:   100,
		FilesystemUsedPercent: 70,
		Status:                "reported",
	}
	testkit.Require(t, NodePressure(node), "expected 90% unavailable capacity to be treated as node pressure")
}

func TestPruneRecoveryRequiresNodeEvidence(t *testing.T) {
	now := time.Now().UTC()
	old := now.Add(-time.Hour)
	recent := now.Add(-time.Minute)
	updater := model.NodeUpdater{ID: "updater-current"}
	node := model.ImageCacheNodeInventory{NodeID: "machine-1", ClusterNodeName: "worker-1", ReportedByNodeUpdaterID: updater.ID, ObservedAt: now}
	failure := model.NodeUpdateTask{ID: "failed", NodeUpdaterID: "updater-previous", ClusterNodeName: node.ClusterNodeName, CompletedAt: &old}
	for _, tc := range []struct {
		name   string
		mutate func(*model.ImageCacheNodeInventory, *[]model.NodeUpdateTask)
		want   string
	}{
		{name: "reenrolled node recovers with fresh evidence"},
		{name: "old reporter cannot authorize recovery", mutate: func(n *model.ImageCacheNodeInventory, _ *[]model.NodeUpdateTask) {
			n.ReportedByNodeUpdaterID = "updater-previous"
		}, want: "awaiting_post_failure_inventory"},
		{name: "inventory at failure is insufficient", mutate: func(n *model.ImageCacheNodeInventory, _ *[]model.NodeUpdateTask) { n.ObservedAt = old }, want: "awaiting_post_failure_inventory"},
		{name: "future observation is insufficient", mutate: func(n *model.ImageCacheNodeInventory, _ *[]model.NodeUpdateTask) { n.ObservedAt = now.Add(time.Minute) }, want: "awaiting_post_failure_inventory"},
		{name: "inventory error is insufficient", mutate: func(n *model.ImageCacheNodeInventory, _ *[]model.NodeUpdateTask) { n.LastError = "incomplete scan" }, want: "awaiting_post_failure_inventory"},
		{name: "latest completion wins over creation order", mutate: func(_ *model.ImageCacheNodeInventory, fs *[]model.NodeUpdateTask) {
			f := failure
			f.ID = "new-failure"
			f.CompletedAt = &recent
			*fs = append(*fs, f)
		}, want: "failure_cooldown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n, failures := node, []model.NodeUpdateTask{failure}
			if tc.mutate != nil {
				tc.mutate(&n, &failures)
			}
			_, reason := RecoveryBlock(n, updater, failures, now)
			testkit.Requiref(t, reason == tc.want, "recovery reason=%q, want %q", reason, tc.want)
		})
	}
}
