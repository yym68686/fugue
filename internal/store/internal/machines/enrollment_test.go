package machines

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/model/edgecohort"
	"fugue/internal/testkit"
)

func TestEdgeAdmissionRequiresExactLiveIntentAndSurvivesRediscovery(t *testing.T) {
	now := time.Now().UTC()
	intent := model.EdgeNodeEnrollment{ID: "fixture-enrollment", NodeID: "node-new", EdgeGroupID: "edge-group-fixture", AuthorityRecordDigest: "sha256:" + strings.Repeat("a", 64), Slot: "a", FenceSequence: 5, BundleVersion: "fixture.p1.r0", WorkerSourceSHA: strings.Repeat("b", 40), WorkerImageDigest: "sha256:" + strings.Repeat("c", 64), IssuedAt: now, ExpiresAt: now.Add(time.Minute)}
	raw, _ := json.Marshal(intent)
	m := model.Machine{ClusterNodeName: intent.NodeID, Policy: model.MachinePolicy{AllowEdge: true, AllowAppRuntime: true}, Labels: map[string]string{model.MachineEdgeEnrollmentLabel: string(raw), "fugue.io/edge-group-id": intent.EdgeGroupID, "fugue.io/edge-workload": "dynamic", edgecohort.PhaseLabel: edgecohort.Preparing}}
	before := m
	testkit.Require(t, !(ApplyEdgeAdmission(&m, "foreign") == nil || !reflect.DeepEqual(before, m)), "foreign intent changed membership")
	testkit.NoErr(t, ApplyEdgeAdmission(&m, intent.ID))
	testkit.Require(t, !(m.Labels[edgecohort.PhaseLabel] != edgecohort.Admitted || !m.Policy.AllowAppRuntime || m.Policy.AllowSharedPool), "admission changed roles")
	next := model.Machine{}
	PreserveEdgeEnrollment(&next, m)
	testkit.Require(t, next.Labels[edgecohort.PhaseLabel] == edgecohort.Admitted, "runtime discovery forgot admitted membership")
	if err := ApplyEdgeEnrollment(&m, intent.EdgeGroupID); err != nil || m.Labels[edgecohort.PhaseLabel] != edgecohort.Admitted {
		t.Fatal("retry demoted admitted node")
	}
}
