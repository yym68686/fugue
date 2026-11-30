package releaseguardian

import (
	"errors"
	"strings"
	"testing"
	"time"

	"fugue/internal/edgegroupfront"
	"fugue/internal/productioncontrol"
	"fugue/internal/releaseguardian/participation"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

func TestObserveParticipationRecoveryNodeHistory(t *testing.T) {
	const namespace = "fixture"
	for _, tc := range []struct {
		name, failure string
		missing       bool
	}{
		{name: "reverted"},
		{name: "verified"},
		{name: "missing index", missing: true},
		{name: "missing index member", missing: true},
		{name: "index read forbidden", failure: "index is unavailable"},
		{name: "index generation mismatch", failure: "not the indexed finalized activation"},
		{name: "different Service", failure: "current physical member and serving Service"},
		{name: "Service changed", failure: "Service changed since the phase observation"},
		{name: "Node changed", failure: "target changed since the phase observation"},
		{name: "archive digest mismatch", failure: "current physical member and serving Service"},
		{name: "archive precedes result", failure: "archive does not follow its result"},
		{name: "mutable receipt", failure: "exact immutable result"},
		{name: "invalid claim", failure: "not the indexed finalized activation"},
		{name: "no write receipt", failure: "not the indexed finalized activation"},
		{name: "projected journal", failure: "projection is not proven empty"},
		{name: "projection drift", failure: "changed during observation"},
		{name: "fence occupied", failure: "fence is occupied or unavailable"},
		{name: "late fence", failure: "fence changed during observation"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			j := nodeWorkerFenceFixture(t)
			member := productioncontrol.ParticipationMember{Node: j.Recipient.Node, NodeUID: j.NodeUID, Group: j.Recipient.Group}
			node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: member.Node, UID: types.UID(member.NodeUID), ResourceVersion: "1",
				Labels: map[string]string{recoveryGroupLabel: member.Group, recoveryEdgeRole: "true"}}}
			node.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
			service := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "serving-front", Namespace: namespace,
				UID: types.UID(j.ServiceUID), ResourceVersion: "2"}}
			baseline := participation.MemberObservation{Node: recoveryObjectVersion(node), Readiness: corev1.ConditionTrue,
				Service: &participation.ServingServiceObservation{Object: recoveryObjectVersion(service), Address: "192.0.2.3"}}

			at := j.CreatedAt.Add(time.Minute)
			state := j.Expected
			state.Generation += 2
			state.PreviousSlot = j.Candidate.Slot
			state.Operation = edgegroupfront.ActivationOperationRollback
			state.Reason = "restore node Worker using journal " + j.Digest
			state.RollbackOfGeneration = state.Generation - 1
			state.UpdatedAt = at
			outcome, workerUID, process := "reverted", j.PredecessorWorkerUID, j.PredecessorProcess
			var witness *NodeWorkerWitness
			if tc.name == "verified" {
				outcome, workerUID, process = "verified", j.CandidateWorkerUID, j.CandidateProcess
				state = edgegroupfront.ActivationState{
					Schema: edgegroupfront.ActivationStateSchemaV1, GroupID: member.Group, Generation: j.Expected.Generation + 1,
					ActiveSlot: j.Candidate.Slot, PreviousSlot: j.Expected.ActiveSlot, BundleGeneration: j.Candidate.BundleGeneration,
					WorkerSourceCommit: j.Candidate.WorkerSourceCommit, WorkerImageDigest: j.Candidate.WorkerImageDigest,
					Authority: edgegroupfront.ActivationAuthority, Operation: edgegroupfront.ActivationOperationPromote,
					UpdatedAt: at, Reason: "advance node Worker using journal " + j.Digest,
				}
				witness = &NodeWorkerWitness{Schema: NodeWorkerWitnessSchema, JournalDigest: j.Digest, ObservedAt: at.Add(5 * time.Second),
					Held:  NodeWorkerConnection{FrontUID: j.Recipient.PodUID, ID: "held", StartedAt: at.Add(-time.Second), Slot: j.Expected.ActiveSlot, Target: "192.0.2.7:28443"},
					Fresh: NodeWorkerConnection{FrontUID: j.Recipient.PodUID, ID: "fresh", StartedAt: at, Slot: j.Candidate.Slot, Target: "192.0.2.7:28444"}}
			}
			claim := &productioncontrol.Claim{
				Scope: productioncontrol.Scope{ClusterID: "fixture", ResourceID: productioncontrol.FrontWorkerResource(namespace, member.Group)},
				Fence: 1, IntentDigest: testDigest, ApprovalDigest: otherDigest,
			}
			newConfig := func(name, kind string, imm bool, data map[string]string) *corev1.ConfigMap {
				m := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace,
					UID: types.UID(name + "-uid"), ResourceVersion: "3", Labels: authorityLabels(member.Group)},
					Immutable: boolPointer(imm), Data: data}
				m.Labels["fugue.pro/authority-kind"] = kind
				return m
			}
			mode := newConfig(NodeWorkerModeName(member.Group), "node-worker-mode", true, nil)
			archive := newConfig(NodeWorkerArchiveName(j.Digest), "node-worker-archive", true, nil)
			receipt := newConfig(NodeWorkerResultName(j.Digest), "node-worker-result", true, nil)
			projection := newConfig(NodeWorkerProjectionName(member.Group, member.Node), nodeWorkerProjectionKind, false, nil)
			projection.Annotations = map[string]string{"fugue.io/edge-node": member.Node}
			archive.CreationTimestamp, receipt.CreationTimestamp = metav1.NewTime(at.Add(time.Minute)), metav1.NewTime(at.Add(10*time.Second))
			indexUID := member.NodeUID
			head := NodeWorkerIndexHead{JournalDigest: j.Digest, Generation: state.Generation}
			terminal := NodeWorkerResult{Schema: nodeWorkerResultSchema, JournalDigest: j.Digest, Outcome: outcome,
				Activation: state, Witness: witness, NativeClaim: claim}
			switch tc.name {
			case "missing index member":
				indexUID = "other-node-uid"
			case "index generation mismatch":
				head.Generation++
			case "different Service":
				service.UID = "replacement-service"
				baseline.Service.Object = recoveryObjectVersion(service)
			case "Service changed":
				service.ResourceVersion = "4"
			case "Node changed":
				node.ResourceVersion = "4"
			case "archive digest mismatch":
				j.CandidateComponent = "different-component"
			case "archive precedes result":
				archive.CreationTimestamp = metav1.NewTime(at)
			case "mutable receipt":
				receipt.Immutable = boolPointer(false)
			case "invalid claim":
				claim.Scope.ResourceID = "another-resource"
			case "no write receipt":
				terminal.Outcome, terminal.Activation = "expired_without_cutover", j.Expected
				head.Generation = j.Expected.Generation
			case "projected journal":
				projection.Data = map[string]string{"journal.json": "pending"}
			}
			archive.Data = map[string]string{"journal.json": mustCanonicalJSON(t, j)}
			receipt.Data = map[string]string{"result.json": mustCanonicalJSON(t, terminal)}
			index := newConfig(NodeWorkerIndexName(member.Group), nodeWorkerIndexKind, false, map[string]string{
				nodeWorkerIndexKey: mustCanonicalJSON(t, NodeWorkerIndex{
					Schema: nodeWorkerIndexSchema, Group: member.Group, Nodes: map[string]NodeWorkerIndexHead{indexUID: head},
				}),
			})
			objects := []runtime.Object{node, service, mode, archive, receipt, projection}
			if tc.name != "missing index" {
				objects = append(objects, index)
			}
			fence := newConfig(FrontRepairFenceName(member.Group), "node-worker-fence", true, nil)
			if tc.name == "fence occupied" {
				objects = append(objects, fence)
			}
			kube := fake.NewSimpleClientset(objects...)
			var projectionReads, fenceReads int
			kube.PrependReactor("get", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
				switch action.(ktesting.GetAction).GetName() {
				case index.Name:
					if tc.name == "index read forbidden" {
						return true, nil, apierrors.NewForbidden(corev1.Resource("configmaps"), index.Name, errors.New("fixture access denied"))
					}
				case projection.Name:
					projectionReads++
					if tc.name == "projection drift" && projectionReads > 1 {
						next := projection.DeepCopy()
						next.ResourceVersion = "4"
						return true, next, nil
					}
				case fence.Name:
					fenceReads++
					if tc.name == "late fence" && fenceReads > 2 {
						return true, fence, nil
					}
				}
				return false, nil, nil
			})
			got, err := ObserveParticipationRecovery(t.Context(), kube, namespace, member, baseline)
			for _, action := range kube.Actions() {
				if action.GetVerb() != "get" || action.GetSubresource() != "" {
					t.Fatalf("history observation issued an unexpected request: %v", action)
				}
			}
			if got.GroupHead != nil || got.Target != nil || got.Reference != nil || got.PublicRoutes != nil {
				t.Fatalf("history cannot prove live serving or group authority: %+v", got)
			}
			if tc.failure != "" {
				if err == nil || !strings.Contains(err.Error(), tc.failure) || got.NodeHistory != nil {
					t.Fatalf("wanted unavailable history matching %q, got %+v, %v", tc.failure, got, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if tc.missing {
				if got.Status != "node_local_recovery_evidence_required" || got.NodeHistory != nil {
					t.Fatalf("missing node history is not positive evidence: %+v", got)
				}
				return
			}
			history := got.NodeHistory
			if history == nil || got.Status != "node_local_terminal_history_matches" || history.Outcome != outcome ||
				history.Worker.RecordDigest != j.Digest || history.Worker.Slot != state.ActiveSlot ||
				history.Worker.FrontGeneration != state.Generation || history.Worker.Source != state.WorkerSourceCommit ||
				history.Worker.ImageDigest != state.WorkerImageDigest || history.Worker.BundleGeneration != state.BundleGeneration ||
				history.FrontPodUID != j.Recipient.PodUID || history.WorkerPodUID != workerUID || history.WorkerProcess != process ||
				history.Index != recoveryObjectVersion(index) || history.Archive != recoveryObjectVersion(archive) ||
				history.Result != recoveryObjectVersion(receipt) || history.Projection != recoveryObjectVersion(projection) ||
				history.Service != *baseline.Service || !history.ActivatedAt.Equal(at) || projectionReads != 2 || fenceReads != 3 {
				t.Fatalf("wrong historical handoff: %+v", history)
			}
		})
	}
}
