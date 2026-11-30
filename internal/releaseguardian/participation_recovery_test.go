package releaseguardian

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/edgegroupfront"
	"fugue/internal/model"
	"fugue/internal/model/edgecohort"
	"fugue/internal/productioncontrol"
	"fugue/internal/releaseguardian/participation"
	"fugue/internal/routeprobe"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

func TestObserveParticipationRecovery(t *testing.T) {
	for _, tc := range []struct {
		name, status, failure string
	}{
		{name: "stable", status: "group_worker_code_matches"},
		{name: "target stale", status: "target_worker_differs_from_committed_authority"},
		{name: "target ambiguous", status: "target_pod_pair_unavailable"},
		{name: "reference held", status: "no_ready_unheld_reference"},
		{name: "reference preparing", status: "no_ready_unheld_reference"},
		{name: "reference wrong owner", status: "no_reference_running_committed_worker"},
		{name: "reference wrong slot", status: "no_reference_running_committed_worker"},
		{name: "reference wrong runtime", status: "no_reference_running_committed_worker"},
		{name: "node mode", status: "node_local_recovery_evidence_required"},
		{name: "in flight", failure: "fence"},
		{name: "group mismatch", failure: "committed authority"},
		{name: "Node drift", failure: "Node identity changed"},
		{name: "authority drift", failure: "changed during observation"},
		{name: "Front selection drift", failure: "changed during observation"},
		{name: "durable activation drift", failure: "changed during observation"},
		{name: "public routes", status: "group_worker_code_matches"},
		{name: "public route wrong node", status: "group_worker_code_matches"},
		{name: "public route wrong bundle", status: "group_worker_code_matches"},
		{name: "public route mixed publication", status: "group_worker_code_matches"},
		{name: "public route expiring", status: "group_worker_code_matches"},
		{name: "public route unavailable", status: "group_worker_code_matches"},
		{name: "public probe before DNS observation", status: "group_worker_code_matches"},
		{name: "Pod drift after Front observation", failure: "Pod changed during the Front observation"},
		{name: "fence appears after Front observation", failure: "fence changed during the Front observation"},
		{name: "truncated pods", failure: "Pod inventory is incomplete"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const ns, group = "fixture", "group-a"
			member := productioncontrol.ParticipationMember{Node: "target", NodeUID: "target-uid", Group: group,
				Front: "front", Workers: productioncontrol.ParticipationWorkers{A: "worker-a", B: "worker-b"},
				Probes: []productioncontrol.ParticipationProbe{
					{Host: "probe-a.example", Path: "/"}, {Host: "probe-b.example", Path: "/health"},
				}}
			meta := func(namespace, name string) metav1.ObjectMeta {
				return metav1.ObjectMeta{Name: name, Namespace: namespace, UID: types.UID(name + "-uid"), ResourceVersion: "1"}
			}
			ds := func(name string) *appsv1.DaemonSet {
				return &appsv1.DaemonSet{ObjectMeta: meta(ns, name), Spec: appsv1.DaemonSetSpec{
					UpdateStrategy: appsv1.DaemonSetUpdateStrategy{Type: appsv1.OnDeleteDaemonSetStrategyType},
					Template:       corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{recoveryGroupLabel: group}}},
				}}
			}
			node := func(name string) *corev1.Node {
				n := &corev1.Node{ObjectMeta: meta("", name)}
				n.Labels = map[string]string{recoveryGroupLabel: group, recoveryEdgeRole: "true"}
				n.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
				return n
			}
			target, reference := node(member.Node), node("reference")
			baseline := participation.MemberObservation{Node: recoveryObjectVersion(target), Readiness: corev1.ConditionTrue,
				Nodes: []participation.ObjectVersion{recoveryObjectVersion(target), recoveryObjectVersion(reference)}}
			if strings.HasPrefix(tc.name, "public") {
				baseline.Service = &participation.ServingServiceObservation{Address: "192.0.2.42"}
				baseline.DNSObserved = tc.name != "public probe before DNS observation"
			}
			head := CurrentAuthority{APIVersion: APIVersion, Kind: CurrentAuthorityKind, GroupID: group, AuthorityEpoch: 2,
				CurrentRecordDigest: testDigest, CurrentWorkerSlot: AuthoritySlotB, CurrentFrontGeneration: 7,
				CurrentBundleGeneration: "serving.p2.r0", CurrentWorkerSourceSHA: testSHA, CurrentWorkerImageDigest: otherDigest,
				PreviousRecordDigest: otherDigest, PreviousWorkerSlot: AuthoritySlotA, PreviousFrontGeneration: 6,
				PreviousBundleGeneration: "serving.p1.r0", PreviousWorkerSourceSHA: strings.Repeat("f", 40), PreviousWorkerImageDigest: testDigest}
			if tc.name == "group mismatch" {
				head.GroupID = "group-other"
			}
			raw, err := json.Marshal(head)
			if err != nil {
				t.Fatal(err)
			}
			authority := &corev1.ConfigMap{ObjectMeta: meta(ns, currentAuthorityName(group)), Data: map[string]string{"authority.json": string(raw)}}
			authority.Labels = map[string]string{"fugue.pro/authority-store": "true", "fugue.pro/group": group}
			front, worker := ds(member.Front), ds(member.Workers.B)
			pod := func(node string, owner *appsv1.DaemonSet) *corev1.Pod {
				isController := true
				p := &corev1.Pod{ObjectMeta: meta(ns, node+"-"+owner.Name)}
				p.OwnerReferences = []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "DaemonSet", Name: owner.Name, UID: owner.UID, Controller: &isController}}
				p.Labels = map[string]string{recoveryGroupLabel: group, "fugue.io/edge-slot": "b"}
				p.Spec.NodeName = node
				p.Status.Phase = corev1.PodRunning
				p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
				if owner == worker {
					image := "registry.example/edge@" + head.CurrentWorkerImageDigest
					p.Annotations = map[string]string{"fugue.pro/source-commit": head.CurrentWorkerSourceSHA}
					p.Spec.Containers = []corev1.Container{{Name: "edge", Image: image}}
					p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "edge", ImageID: image, Ready: true,
						State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}
				}
				return p
			}
			targetWorker, refWorker := pod("target", worker), pod("reference", worker)
			objects := []runtime.Object{authority, target, reference, front, worker, pod("target", front), pod("reference", front), targetWorker, refWorker}
			switch tc.name {
			case "target stale":
				targetWorker.Annotations["fugue.pro/source-commit"] = head.PreviousWorkerSourceSHA
			case "target ambiguous":
				extra := targetWorker.DeepCopy()
				extra.Name, extra.UID = "target-extra", "target-extra-uid"
				objects = append(objects, extra)
			case "reference held":
				reference.Annotations = map[string]string{edgecohort.ReleaseHoldAnnotation: ""}
			case "reference preparing":
				reference.Labels["fugue.io/edge-enrollment-phase"] = "preparing"
			case "reference wrong owner":
				refWorker.OwnerReferences[0].UID = "foreign-uid"
			case "reference wrong slot":
				refWorker.Labels["fugue.io/edge-slot"] = "a"
			case "reference wrong runtime":
				refWorker.Status.ContainerStatuses[0].ImageID = "registry.example/edge@" + head.PreviousWorkerImageDigest
			case "node mode":
				objects = append(objects, &corev1.ConfigMap{ObjectMeta: meta(ns, NodeWorkerModeName(group))})
			case "in flight":
				objects = append(objects, &corev1.ConfigMap{ObjectMeta: meta(ns, FrontRepairFenceName(group))})
			case "Node drift":
				reference.ResourceVersion = "2"
			}
			kube := fake.NewSimpleClientset(objects...)
			// The fake tracker does not set collection resourceVersions.
			for _, resource := range []string{"nodes", "pods"} {
				kube.PrependReactor("list", resource, func(action ktesting.Action) (bool, runtime.Object, error) {
					gvk := corev1.SchemeGroupVersion.WithKind("Node")
					if resource == "pods" {
						gvk.Kind = "Pod"
					}
					result, err := kube.Tracker().List(action.GetResource(), gvk, action.GetNamespace())
					if err != nil {
						return true, nil, err
					}
					switch list := result.(type) {
					case *corev1.NodeList:
						list.ResourceVersion = "10"
					case *corev1.PodList:
						list.ResourceVersion = "11"
						if tc.name == "truncated pods" {
							list.Continue = "next"
						}
					}
					return true, result, nil
				})
			}
			if tc.name == "authority drift" {
				reads := 0
				kube.PrependReactor("get", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
					if action.(ktesting.GetAction).GetName() != authority.Name {
						return false, nil, nil
					}
					reads++
					next := authority.DeepCopy()
					if reads > 1 {
						next.ResourceVersion = "2"
					}
					return true, next, nil
				})
			}
			if tc.name == "Pod drift after Front observation" {
				kube.PrependReactor("get", "pods", func(action ktesting.Action) (bool, runtime.Object, error) {
					if action.(ktesting.GetAction).GetName() != targetWorker.Name {
						return false, nil, nil
					}
					next := targetWorker.DeepCopy()
					next.ResourceVersion = "2"
					return true, next, nil
				})
			}
			if tc.name == "fence appears after Front observation" {
				reads := 0
				kube.PrependReactor("get", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
					if action.(ktesting.GetAction).GetName() != FrontRepairFenceName(group) {
						return false, nil, nil
					}
					reads++
					if reads > 2 {
						return true, &corev1.ConfigMap{ObjectMeta: meta(ns, FrontRepairFenceName(group))}, nil
					}
					return true, nil, apierrors.NewNotFound(corev1.Resource("configmaps"), FrontRepairFenceName(group))
				})
			}
			var targetReads atomic.Int32
			stableActivation := edgegroupfront.DurableActivationObservation{
				Status: edgegroupfront.DurableActivationMatched, Group: group, Digest: otherDigest, UpdatedAt: time.Unix(1700000000, 0).UTC(),
			}
			probe := func(_ context.Context, front, worker *corev1.Pod, current participation.RecoveryWorkerAuthority) (string, edgegroupfront.DurableActivationObservation) {
				if front.Spec.NodeName != worker.Spec.NodeName || current.RecordDigest != head.CurrentRecordDigest {
					t.Error("probe did not receive the physically bound peer and committed revision")
				}
				if front.Spec.NodeName == member.Node && targetReads.Add(1) > 1 {
					switch tc.name {
					case "Front selection drift":
						return frontSelectionDiffers, edgegroupfront.DurableActivationObservation{}
					case "durable activation drift":
						changed := stableActivation
						changed.Digest = testDigest
						return frontMatchesCommitted, changed
					}
				}
				return frontMatchesCommitted, stableActivation
			}
			var routeReads atomic.Int32
			at := time.Now()
			publicProbe := func(_ context.Context, host, path, address, state string, timeout time.Duration) (routeprobe.Proof, error) {
				routeReads.Add(1)
				if address != baseline.Service.Address || state != "" || timeout != 5*time.Second ||
					(host != "probe-a.example" || path != "/") && (host != "probe-b.example" || path != "/health") {
					t.Errorf("probe escaped the approved target: %q %q %q %q %v", host, path, address, state, timeout)
				}
				result := routeprobe.Proof{EdgeID: member.Node, GroupID: member.Group, Version: head.CurrentBundleGeneration,
					CheckedAt: at, ValidUntil: at.Add(time.Minute), Digest: testDigest,
					TrafficRelease: &model.TrafficReleaseBinding{ReleaseID: "publication-a"}}
				if host == "probe-b.example" {
					switch tc.name {
					case "public route wrong node":
						result.EdgeID = "different-node"
					case "public route wrong bundle":
						result.Version = head.PreviousBundleGeneration
					case "public route mixed publication":
						result.TrafficRelease.ReleaseID = "publication-b"
					case "public route expiring":
						result.ValidUntil = at.Add(5 * time.Second)
					case "public route unavailable":
						return routeprobe.Proof{}, errors.New("network unavailable")
					}
				}
				return result, nil
			}
			got, err := observeParticipationRecovery(t.Context(), kube, ns, member, baseline, probe, publicProbe)
			for _, action := range kube.Actions() {
				if verb := action.GetVerb(); verb != "get" && verb != "list" {
					t.Fatalf("unexpected recovery observation verb %q", verb)
				}
			}
			if tc.failure != "" {
				if err == nil || !strings.Contains(err.Error(), tc.failure) || got.Status != "" || got.GroupHead != nil {
					t.Fatalf("expected diagnostic failure %q and no evidence, got %+v, %v", tc.failure, got, err)
				}
				return
			}
			if err != nil || got.Status != tc.status {
				t.Fatalf("expected %q, got %+v, %v", tc.status, got, err)
			}
			if tc.name == "node mode" && (got.GroupHead != nil || got.Target != nil || got.Reference != nil) {
				t.Fatalf("unexpected whole-group results in node-local mode: %+v", got)
			}
			if tc.name == "stable" && (got.Target == nil || !got.Target.WorkerCommitted || got.Reference == nil ||
				got.Target.FrontSelection != frontMatchesCommitted || !got.Reference.WorkerCommitted ||
				got.Reference.FrontSelection != frontMatchesCommitted || got.Reference.WorkerRuntimeDigest != head.CurrentWorkerImageDigest ||
				got.Target.DurableActivation != stableActivation || got.Reference.DurableActivation != stableActivation ||
				got.Reference.Node.Name != "reference" || got.GroupHead == nil ||
				got.GroupHead.Current.Slot != "b" || got.GroupHead.Previous == nil || got.GroupHead.Previous.Slot != "a") {
				t.Fatalf("missing exact current, previous or physical results: %+v", got)
			}
			if tc.name == "target stale" && (got.Target == nil || got.Target.FrontSelection != frontSelectionDiffers ||
				got.Target.DurableActivation != (edgegroupfront.DurableActivationObservation{})) {
				t.Fatalf("stale Worker must not be reported as the actual committed process: %+v", got)
			}
			if !baseline.DNSObserved {
				if routeReads.Load() != 0 || got.PublicRoutes != nil {
					t.Fatalf("observed public routes without a bound DNS observation: %+v", got.PublicRoutes)
				}
				return
			}
			if routeReads.Load() != 2 || got.PublicRoutes == nil || got.PublicRoutes.Address != baseline.Service.Address {
				t.Fatalf("missing route checks for the bound Service: %+v, calls %d", got.PublicRoutes, routeReads.Load())
			}
			if tc.name == "public routes" {
				if got.PublicRoutes.Status != "public_routes_match_committed_bundle" || len(got.PublicRoutes.Probes) != 2 ||
					got.PublicRoutes.Probes[0].Host != member.Probes[0].Host || got.PublicRoutes.Probes[1].Host != member.Probes[1].Host {
					t.Fatalf("expected the complete approved probe set in topology order: %+v", got.PublicRoutes)
				}
			} else if got.PublicRoutes.Status != "public_route_proof_unavailable" || len(got.PublicRoutes.Probes) != 0 {
				t.Fatalf("retained partial or invalid route observations: %+v", got.PublicRoutes)
			}
		})
	}
}
