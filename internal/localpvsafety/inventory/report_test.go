package inventory

import (
	"errors"
	"slices"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestReporterPersistsOnlyPreparedSnapshotAndPropagatesFailure(t *testing.T) {
	storeError := errors.New("snapshot unavailable")
	known := false
	calls := 0
	reporter := NewReporter(func(in model.LocalPVInventory) (model.LocalPVInventory, error) {
		calls++
		testkit.Requiref(t, !(in.ReportedByNodeUpdaterID != "authenticated" || in.ClusterNodeName != "node" ||
			in.BoundPVCountKnown || in.BoundPVCount != -1 || in.SafeToDecommission), "writer received unprepared or unsafe input: %+v", in)
		return model.LocalPVInventory{}, storeError
	})
	_, err := reporter.Report(model.LocalPVInventory{ReportedByNodeUpdaterID: "untrusted", SafeToDecommission: true},
		model.NodeUpdater{ID: "authenticated", ClusterNodeName: "node"}, &known, nil)
	testkit.Requiref(t, !(calls != 1 || !errors.Is(err, storeError)), "writes=%d, error=%v", calls, err)
}

func TestPrepareReportSuppliesIdentityAndRecomputesEligibility(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.FixedZone("test", 3600))
	source := model.LocalPVInventory{
		NodeID: " reported-node ", ImagePath: "/storage/volume.img",
		LoopDevice: "/dev/loop-test", LVCount: 1, SafeToDecommission: true,
		ReportedByNodeUpdaterID: "untrusted",
	}
	updater := model.NodeUpdater{ID: "authenticated", MachineID: "machine", ClusterNodeName: " node ", RuntimeID: " runtime "}
	result := prepareReport(source, updater, nil, func() time.Time { return now }, func(*model.LocalPVInventory) {
		t.Fatal("legacy report with a known zero must not require a Kubernetes observation")
	})
	testkit.Requiref(t, !(result.NodeID != "reported-node" || result.ClusterNodeName != "node" || result.RuntimeID != "runtime" || result.ReportedByNodeUpdaterID != "authenticated"), "unexpected report identity: %+v", result)
	testkit.Requiref(t, !(!result.BoundPVCountKnown || result.SafeToDecommission || !slices.Equal(result.UnsafeReasons, []string{"active_lvs_present"})), "report safety was not recomputed: %+v", result)
	testkit.Requiref(t, !(!result.ObservedAt.Equal(now) || result.ObservedAt.Location() != time.UTC), "unexpected observation time: %v", result.ObservedAt)
}

func TestPrepareReportChecksUnknownBindingsThroughReadAdapter(t *testing.T) {
	unknown := false
	for _, tc := range []struct {
		name   string
		known  *bool
		count  int
		reason string
	}{
		{name: "explicitly unknown", known: &unknown},
		{name: "negative sentinel", count: -1},
		{name: "legacy kubectl failure", reason: "kubectl_pv_unavailable"},
		{name: "legacy count unknown", reason: "bound_pv_count_unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
			in := model.LocalPVInventory{BoundPVCount: tc.count, UnsafeReasons: []string{tc.reason}, ObservedAt: at}
			calls := 0
			got := prepareReport(in, model.NodeUpdater{ClusterNodeName: "node"}, tc.known, func() time.Time {
				t.Fatal("must preserve the supplied timestamp")
				return time.Time{}
			}, func(report *model.LocalPVInventory) {
				calls++
				testkit.Require(t, report.ClusterNodeName == "node", "observer did not receive the resolved node")
				report.UnsafeReasons[0] = ""
				report.BoundPVCount = 2
				report.BoundPVCountKnown = true
			})
			testkit.Requiref(t, !(calls != 1 || got.BoundPVCount != 2 || !got.BoundPVCountKnown || !slices.Contains(got.UnsafeReasons, "bound_pvs_present") ||
				in.UnsafeReasons[0] != tc.reason || !got.ObservedAt.Equal(at)), "observation or input isolation failed: calls=%d result=%+v source=%+v", calls, got, in)
		})
	}
}
