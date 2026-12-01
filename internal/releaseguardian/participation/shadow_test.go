package participation

import (
	"encoding/json"
	"maps"
	"strings"
	"testing"
	"time"

	"fugue/internal/model/edgecohort"
	"fugue/internal/productioncontrol"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestParticipationPreviewPhaseAndRecoveryBoundary(t *testing.T) {
	testParticipationPreviewPhaseAndRecoveryBoundary(t, nil)
}

func testParticipationPreviewPhaseAndRecoveryBoundary(t *testing.T,
	compare func(*testing.T, productioncontrol.ParticipationPolicy, ParticipationSnapshot, time.Time, ParticipationPreview)) {
	t.Helper()
	now := time.Date(2026, 4, 13, 12, 0, 0, 0, time.UTC)
	member := productioncontrol.ParticipationMember{Node: "node-a", NodeUID: "uid-a", Group: "cell-a",
		Component: "release-a", Front: "front-a", Workers: productioncontrol.ParticipationWorkers{A: "worker-a", B: "worker-b"},
		Reason: "network_unavailable", StableSeconds: 300}
	adopt := true
	member.AdoptHold = &adopt
	policy := productioncontrol.ParticipationPolicy{Namespace: "fixture", Members: []productioncontrol.ParticipationMember{member}}
	for _, tc := range []struct {
		name      string
		ready     bool
		transport bool
		heartbeat bool
		excluded  bool
		state     ParticipationPhase
		stateAge  time.Duration
		phase     ParticipationPhase
		action    ParticipationAction
	}{
		{"offline first observation", false, false, false, false, "", 0, ParticipationOffline, ParticipationHold},
		{"offline no duplicate", false, false, false, false, ParticipationOffline, time.Hour, ParticipationOffline, ParticipationNone},
		{"unverified exclusion", true, true, false, false, "", 0, ParticipationActive, ParticipationNone},
		{"verified DNS exclusion", true, true, false, true, "", 0, ParticipationOffline, ParticipationHold},
		{"verified returning member", true, true, true, true, ParticipationOffline, time.Hour, ParticipationRecovering, ParticipationHold},
		{"before stabilization", true, true, true, true, ParticipationRecovering, time.Minute, ParticipationRecovering, ParticipationNone},
		{"after stabilization", true, true, true, true, ParticipationRecovering, time.Hour, ParticipationRecovering, ParticipationReviewRecovery},
		{"after stabilization without transport", true, false, false, false, ParticipationRecovering, time.Hour, ParticipationRecovering, ParticipationReviewRecovery},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := participationFixtureSnapshot(t, policy, now, tc.state, tc.stateAge)
			if tc.ready {
				s.Node.Status.Conditions[0].Status = corev1.ConditionTrue
			}
			if tc.transport {
				s.Transport = &ParticipationTransport{Node: member.Node, Group: member.Group, PublicIPv4: "192.0.2.4",
					ExternalIPs: []string{"192.0.2.4"}, DNSState: "suspended", DNSReason: member.Reason, HeartbeatFresh: tc.heartbeat}
				if tc.excluded {
					s.Transport.DNSServingEvidence = "excluded_from_verified_full"
				}
			}
			preview, err := PreviewParticipation(policy, member.Node, s, now)
			if err != nil || preview.Phase != tc.phase || preview.Action != tc.action {
				t.Fatalf("native preview %+v, %v; wanted %s/%s", preview, err, tc.phase, tc.action)
			}
			if preview.Node != s.Node.Name || preview.NodeUID != string(s.Node.UID) || preview.ResourceVersion != s.Node.ResourceVersion {
				t.Fatalf("native preview lost its exact Node predecessor: %+v", preview)
			}
			if tc.action == ParticipationHold {
				if preview.HoldPlan == nil || !maps.Equal(preview.HoldPlan.Before, s.Node.Annotations) ||
					preview.HoldPlan.After["fixture"] != s.Node.Annotations["fixture"] ||
					preview.HoldPlan.After[participationAnnotation] == "" || preview.HoldPlan.After[edgecohort.ReleaseHoldAnnotation] == "" {
					t.Fatalf("native hold lost its rollback, owner, or unchanged annotations: %+v", preview.HoldPlan)
				}
			} else if preview.HoldPlan != nil {
				t.Fatal("native preview proposed an unexpected hold patch")
			}
			if compare != nil {
				compare(t, policy, s, now, preview)
			}
		})
	}
}

func TestReplayParticipationBindsApprovedTopologyAndStaysAdvisory(t *testing.T) {
	now := time.Date(2026, 4, 13, 12, 0, 0, 0, time.UTC)
	adopt := true
	policy := productioncontrol.ParticipationPolicy{Generation: 7, Namespace: "fixture", Members: []productioncontrol.ParticipationMember{{
		Node: "node-a", NodeUID: "uid-a", Group: "cell-a", Component: "release-a", Front: "front-a",
		Workers: productioncontrol.ParticipationWorkers{A: "worker-a", B: "worker-b"}, Reason: "network_unavailable",
		AdoptHold: &adopt, StableSeconds: 300,
	}}}
	snapshot := participationFixtureSnapshot(t, policy, now, "", 0)
	before := maps.Clone(snapshot.Node.Annotations)
	head := productioncontrol.VerifiedParticipationTopology{
		Version:      productioncontrol.Version{Generation: policy.Generation, Digest: digest([]byte("approved topology"))},
		IntentDigest: digest([]byte("intent")), ApprovalDigest: digest([]byte("approval")),
		RecordedAt: now.Add(-time.Minute), Policy: policy,
	}
	in := ReplayInput{Schema: ReplaySchema, Cluster: "cluster-a", Topology: ReplayVersion{Generation: head.Version.Generation, Digest: head.Version.Digest},
		ObservedAt: now.Add(-time.Second), Observations: &snapshot}
	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	report, err := ReplayParticipation("cluster-a", "node-a", head, raw, now)
	if err != nil || report.Kind != "untrusted_snapshot_replay" || report.ExecutionEvidence ||
		report.Preview.Action != ParticipationHold || report.Preview.HoldPlan == nil ||
		!maps.Equal(snapshot.Node.Annotations, before) || report.ObservationDigest != digest(raw) {
		t.Fatalf("advisory replay was not correctly bound: %+v, %v", report, err)
	}

	changedTopology := in
	changedTopology.Topology.Digest = digest([]byte("different topology"))
	changed, _ := json.Marshal(changedTopology)
	if _, err := ReplayParticipation("cluster-a", "node-a", head, changed, now); err == nil {
		t.Fatal("replay accepted a topology other than the authenticated head")
	}
	duplicateField := strings.Replace(string(raw), `"schema":"`+ReplaySchema+`"`,
		`"schema":"`+ReplaySchema+`","schema":"`+ReplaySchema+`"`, 1)
	if _, err := ReplayParticipation("cluster-a", "node-a", head, []byte(duplicateField), now); err == nil {
		t.Fatal("replay accepted a duplicate schema field")
	}
	if _, err := ReplayParticipation("other-cluster", "node-a", head, raw, now); err == nil {
		t.Fatal("replay accepted an observation from another journal cluster")
	}
}

func TestParticipationPreviewPreservesHoldsOnUnprovenOwnership(t *testing.T) {
	now := time.Date(2026, 4, 13, 12, 0, 0, 0, time.UTC)
	adopt := false
	policy := productioncontrol.ParticipationPolicy{Namespace: "fixture", Members: []productioncontrol.ParticipationMember{{
		Node: "node-a", NodeUID: "uid-a", Group: "cell-a", Component: "release-a", Front: "front-a",
		Workers: productioncontrol.ParticipationWorkers{A: "worker-a", B: "worker-b"}, Reason: "network_unavailable",
		StableSeconds: 300, AdoptHold: &adopt,
	}}}
	for name, modify := range map[string]func(*ParticipationSnapshot){
		"replacement Node":      func(s *ParticipationSnapshot) { s.Node.UID = "foreign" },
		"inventory drift":       func(s *ParticipationSnapshot) { s.Inventory.Items[0].ResourceVersion = "99" },
		"no alternative member": func(s *ParticipationSnapshot) { s.Inventory.Items[1].Labels["fugue.io/schedulable"] = "false" },
		"no reader baseline":    func(s *ParticipationSnapshot) { s.ValidatedReaderBaseline = 0 },
		"manual hold": func(s *ParticipationSnapshot) {
			s.Node.Annotations[edgecohort.ReleaseHoldAnnotation] = `{"schema":"fugue.edge-release-hold/v1","node_uid":"uid-a","edge_group_id":"cell-a","reason":"maintenance"}`
		},
		"retained workload drift": func(s *ParticipationSnapshot) {
			s.Retained[0].Spec.UpdateStrategy.Type = appsv1.RollingUpdateDaemonSetStrategyType
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := participationFixtureSnapshot(t, policy, now, "", 0)
			modify(&s)
			if p, err := PreviewParticipation(policy, "node-a", s, now); err == nil || p.Action == ParticipationHold {
				t.Fatalf("unproven ownership produced an action: %+v, %v", p, err)
			}
		})
	}
}

func participationFixtureSnapshot(t *testing.T, policy productioncontrol.ParticipationPolicy, now time.Time, state ParticipationPhase, age time.Duration) ParticipationSnapshot {
	t.Helper()
	m := policy.Members[0]
	n := corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: m.Node, UID: "uid-a", ResourceVersion: "10",
		Labels: map[string]string{participationRole: "true", participationGroup: m.Group}, Annotations: map[string]string{"fixture": "preserve"}},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionUnknown,
			LastTransitionTime: metav1.NewTime(now.Add(-2 * time.Hour))}}}}
	if state != "" {
		identity, _ := json.Marshal(map[string]string{"node": m.Node, "node_uid": m.NodeUID, "group": m.Group, "component": m.Component})
		raw, _ := json.Marshal(memberParticipationState{participationStateSchema, digest(identity), state, now.Add(-age)})
		n.Annotations[participationAnnotation] = string(raw)
		raw, _ = json.Marshal(edgecohort.ReleaseHold{Schema: edgecohort.ReleaseHoldSchema, NodeUID: m.NodeUID, EdgeGroupID: m.Group, Reason: m.Reason})
		n.Annotations[edgecohort.ReleaseHoldAnnotation] = string(raw)
	}
	ref := n.DeepCopy()
	ref.Name, ref.UID, ref.Annotations = "ref-node", "ref-uid", nil
	s := ParticipationSnapshot{Node: n, Inventory: &corev1.NodeList{Items: []corev1.Node{*n.DeepCopy(), *ref}}, ValidatedReaderBaseline: 2}
	for _, name := range []string{m.Front, m.Workers.A, m.Workers.B} {
		s.Retained = append(s.Retained, appsv1.DaemonSet{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: policy.Namespace, UID: "workload-uid"},
			Spec: appsv1.DaemonSetSpec{UpdateStrategy: appsv1.DaemonSetUpdateStrategy{Type: appsv1.OnDeleteDaemonSetStrategyType},
				Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{participationGroup: m.Group}}}}})
	}
	return s
}
