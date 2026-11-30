package releaseguardian

import (
	"context"
	"encoding/json"
	"errors"
	"path"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/edgegroupfront"
	"fugue/internal/model"
	"fugue/internal/productioncontrol"
	"fugue/internal/releaseguardian/participation"
	"fugue/internal/routeprobe"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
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
		{name: "live activated verified"},
		{name: "live activated reverted"},
		{name: "live Front replaced"},
		{name: "live process restarted"},
		{name: "live wrong image"},
		{name: "live wrong mount"},
		{name: "live competing listener"},
		{name: "live competing Service", failure: "another Service claims"},
		{name: "live wrong endpoint"},
		{name: "live disk mismatch"},
		{name: "live stale disk time"},
		{name: "live late endpoint drift", failure: "live binding changed"},
		{name: "live late history drift", failure: "authority changed"},
		{name: "live stale route proof"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			j := nodeWorkerFenceFixture(t)
			live := strings.HasPrefix(tc.name, "live ")
			if live {
				j.PredecessorProcess = edgegroupfront.NodeWorkerProcessDigest("containerd://previous-edge", "containerd://previous-caddy")
				j.CandidateProcess = edgegroupfront.NodeWorkerProcessDigest("containerd://next-edge", "containerd://next-caddy")
				var err error
				if j, err = j.Seal(); err != nil {
					t.Fatal(err)
				}
			}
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
			if tc.name == "verified" || tc.name == "live activated verified" {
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
			var fixture nodeLiveFixture
			if live {
				baseline.DNSObserved = true
				member.Probes = []productioncontrol.ParticipationProbe{{Host: "a.example", Path: "/"}, {Host: "b.example", Path: "/health"}}
				fixture = newNodeLiveFixture(t, tc.name, j, service, terminal)
				objects = append(objects, fixture.objects...)
			}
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
					if tc.name == "projection drift" && projectionReads > 1 || tc.name == "live late history drift" && projectionReads == 3 {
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
			if live {
				assertNodeLiveRecovery(t, tc.name, tc.failure, kube, member, baseline, j, terminal, fixture)
				return
			}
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

type nodeLiveFixture struct {
	objects       []runtime.Object
	front, worker *corev1.Pod
}

func newNodeLiveFixture(t *testing.T, name string, j edgegroupfront.NodeWorkerJournal, service *corev1.Service, terminal NodeWorkerResult) nodeLiveFixture {
	t.Helper()
	const publicIP = "192.0.2.3"
	ns, node, group := service.Namespace, j.Recipient.Node, j.Recipient.Group
	local := func(name, uid, ip string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, UID: types.UID(uid), ResourceVersion: "6",
				Labels: map[string]string{recoveryGroupLabel: group, "fugue.io/edge-node": node}},
			Spec: corev1.PodSpec{NodeName: node, Volumes: []corev1.Volume{{Name: "activation", VolumeSource: corev1.VolumeSource{
				HostPath: &corev1.HostPathVolumeSource{Path: "/var/lib/fixture/activation"},
			}}}},
			Status: corev1.PodStatus{PodIP: ip, HostIP: publicIP, Phase: corev1.PodRunning,
				Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
		}
	}
	mount := func(readOnly bool) corev1.VolumeMount {
		return corev1.VolumeMount{Name: "activation", MountPath: path.Dir(edgegroupfront.NativeStatePath), ReadOnly: readOnly}
	}
	container := func(name, id string) corev1.ContainerStatus {
		return corev1.ContainerStatus{Name: name, Ready: true, ContainerID: "containerd://" + id,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}
	}
	service.Spec = corev1.ServiceSpec{
		Type: corev1.ServiceTypeClusterIP, ExternalTrafficPolicy: corev1.ServiceExternalTrafficPolicyLocal,
		ExternalIPs: []string{publicIP}, Selector: map[string]string{"app": "front", "fugue.io/edge-node": node},
		Ports: []corev1.ServicePort{
			{Name: "http", Port: 80, TargetPort: intstr.FromInt(80), Protocol: corev1.ProtocolTCP},
			{Name: "https", Port: 443, TargetPort: intstr.FromInt(443), Protocol: corev1.ProtocolTCP},
		},
	}
	service.Labels = map[string]string{"app.kubernetes.io/managed-by": "fugue-front-serving-transport"}
	front := local("front", j.Recipient.PodUID, "10.40.0.3")
	if name == "live Front replaced" {
		front.UID = "different-front"
	}
	front.Labels["app"] = "front"
	front.Spec.Containers = []corev1.Container{{Name: "edge-front", VolumeMounts: []corev1.VolumeMount{mount(false)}}}
	front.Status.ContainerStatuses = []corev1.ContainerStatus{container("edge-front", "live-front")}
	workerUID, slotPort, prefix := j.CandidateWorkerUID, int32(j.CandidateHTTPSPort()), "next"
	if terminal.Outcome == "reverted" {
		workerUID, slotPort, prefix = j.PredecessorWorkerUID, 28443, "previous"
	}
	worker := local("worker", workerUID, "10.40.0.4")
	image := "registry.example/edge@" + terminal.Activation.WorkerImageDigest
	worker.Labels["fugue.io/edge-slot"] = terminal.Activation.ActiveSlot
	worker.Annotations = map[string]string{"fugue.pro/source-commit": terminal.Activation.WorkerSourceCommit}
	worker.Spec.Containers = []corev1.Container{
		{Name: "edge", Image: image, VolumeMounts: []corev1.VolumeMount{mount(true)}},
		{Name: "caddy", Ports: []corev1.ContainerPort{{Name: "https-slot", ContainerPort: slotPort, HostPort: slotPort}}},
	}
	worker.Status.ContainerStatuses = []corev1.ContainerStatus{container("edge", prefix+"-edge"), container("caddy", prefix+"-caddy")}
	worker.Status.ContainerStatuses[0].ImageID = image
	httpName, httpsName, httpPort, httpsPort, tcp := "http", "https", int32(80), int32(443), corev1.ProtocolTCP
	endpoint := &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{Name: "serving-1", Namespace: ns, UID: "endpoint-uid", ResourceVersion: "7",
			Labels:          map[string]string{discoveryv1.LabelServiceName: service.Name},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(service, corev1.SchemeGroupVersion.WithKind("Service"))}},
		AddressType: discoveryv1.AddressTypeIPv4,
		Ports: []discoveryv1.EndpointPort{
			{Name: &httpName, Port: &httpPort, Protocol: &tcp},
			{Name: &httpsName, Port: &httpsPort, Protocol: &tcp},
		},
		Endpoints: []discoveryv1.Endpoint{{Addresses: []string{front.Status.PodIP}, NodeName: &node,
			Conditions: discoveryv1.EndpointConditions{Ready: boolPointer(true), Serving: boolPointer(true)},
			TargetRef:  &corev1.ObjectReference{Kind: "Pod", UID: front.UID, Namespace: ns, Name: front.Name}}},
	}
	objects := []runtime.Object{front, worker, endpoint}
	switch name {
	case "live process restarted":
		worker.Status.ContainerStatuses[1].ContainerID = "containerd://replaced-caddy"
	case "live wrong image":
		worker.Status.ContainerStatuses[0].ImageID = "registry.example/edge@" + testDigest
	case "live wrong mount":
		worker.Spec.Volumes[0].HostPath.Path = "/var/lib/fixture/different"
	case "live competing listener":
		extra := local("foreign", "foreign-uid", "10.40.0.5")
		extra.Spec.Containers = []corev1.Container{{Name: "other", Ports: []corev1.ContainerPort{{HostPort: slotPort}}}}
		objects = append(objects, extra)
	case "live competing Service":
		extra := service.DeepCopy()
		extra.Name, extra.UID, extra.Labels = "foreign-service", "foreign-service-uid", nil
		objects = append(objects, extra)
	case "live wrong endpoint":
		endpoint.Endpoints[0].TargetRef.UID = "different-front-uid"
	}
	return nodeLiveFixture{objects: objects, front: front, worker: worker}
}

func assertNodeLiveRecovery(t *testing.T, name, failure string, kube *fake.Clientset, member productioncontrol.ParticipationMember,
	baseline participation.MemberObservation, j edgegroupfront.NodeWorkerJournal, terminal NodeWorkerResult, fixture nodeLiveFixture) {
	t.Helper()
	kube.PrependReactor("list", "services", func(action ktesting.Action) (bool, runtime.Object, error) {
		list, err := kube.Tracker().List(action.GetResource(), corev1.SchemeGroupVersion.WithKind("Service"), action.GetNamespace())
		if err == nil {
			list.(*corev1.ServiceList).ResourceVersion = "19"
		}
		return true, list, err
	})
	kube.PrependReactor("list", "pods", func(action ktesting.Action) (bool, runtime.Object, error) {
		list, err := kube.Tracker().List(action.GetResource(), corev1.SchemeGroupVersion.WithKind("Pod"), action.GetNamespace())
		if err == nil {
			list.(*corev1.PodList).ResourceVersion = "20"
		}
		return true, list, err
	})
	sliceReads := 0
	kube.PrependReactor("list", "endpointslices", func(action ktesting.Action) (bool, runtime.Object, error) {
		list, err := kube.Tracker().List(action.GetResource(), discoveryv1.SchemeGroupVersion.WithKind("EndpointSlice"), action.GetNamespace())
		if err == nil {
			slices := list.(*discoveryv1.EndpointSliceList)
			slices.ResourceVersion = "21"
			sliceReads++
			if name == "live late endpoint drift" && sliceReads == 3 {
				slices.Items[0].ResourceVersion = "8"
			}
		}
		return true, list, err
	})
	state := terminal.Activation
	raw, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	frontReads := 0
	frontProbe := func(_ context.Context, front, worker *corev1.Pod, authority participation.RecoveryWorkerAuthority) (string, edgegroupfront.DurableActivationObservation) {
		frontReads++
		if front.UID != fixture.front.UID || worker.UID != fixture.worker.UID || authority.RecordDigest != j.Digest {
			t.Errorf("unexpected live probe binding: %s %s %+v", front.UID, worker.UID, authority)
		}
		disk := edgegroupfront.DurableActivationObservation{
			Status: edgegroupfront.DurableActivationMatched, Group: member.Group,
			Digest: digest(append(raw, '\n')), UpdatedAt: state.UpdatedAt,
		}
		if name == "live disk mismatch" {
			disk.Digest = otherDigest
		}
		if name == "live stale disk time" {
			disk.UpdatedAt = disk.UpdatedAt.Add(-time.Second)
		}
		return frontMatchesCommitted, disk
	}
	var routeReads atomic.Int32
	routeProbe := func(_ context.Context, host, path, address, routeState string, _ time.Duration) (routeprobe.Proof, error) {
		routeReads.Add(1)
		if address != baseline.Service.Address || routeState != "" ||
			(host != "a.example" || path != "/") && (host != "b.example" || path != "/health") {
			t.Errorf("unexpected public route target: %s %s %s %s", host, path, address, routeState)
		}
		at := time.Now()
		valid := at.Add(time.Minute)
		if name == "live stale route proof" {
			valid = at
		}
		return routeprobe.Proof{EdgeID: member.Node, GroupID: member.Group, Version: state.BundleGeneration,
			CheckedAt: at, ValidUntil: valid, TrafficRelease: &model.TrafficReleaseBinding{ReleaseID: "fixture"}}, nil
	}
	got, err := observeParticipationRecovery(t.Context(), kube, fixture.front.Namespace, member, baseline, frontProbe, routeProbe)
	for _, action := range kube.Actions() {
		if (action.GetVerb() != "get" && action.GetVerb() != "list") || action.GetSubresource() != "" {
			t.Fatalf("unexpected live shadow request: %s %s", action.GetVerb(), action.GetSubresource())
		}
	}
	if failure != "" {
		wantRoutes := int32(2)
		if name == "live competing Service" {
			wantRoutes = 0
		}
		if err == nil || !strings.Contains(err.Error(), failure) || got.NodeHistory != nil || got.PublicRoutes != nil || routeReads.Load() != wantRoutes {
			t.Fatalf("ambiguous or changing binding should drop all findings: %+v, %v", got, err)
		}
		return
	}
	if err != nil || got.NodeHistory == nil || got.Reference != nil || got.GroupHead != nil {
		t.Fatalf("unexpected node-local evidence: %+v, %v", got, err)
	}
	switch name {
	case "live process restarted", "live wrong image", "live wrong mount", "live competing listener", "live wrong endpoint":
		if got.Status != "node_local_runtime_binding_unavailable" || got.Target != nil || got.PublicRoutes != nil || frontReads != 0 || routeReads.Load() != 0 {
			t.Fatalf("unbound workload must not be probed: %+v", got)
		}
	case "live disk mismatch", "live stale disk time":
		if got.Status != "node_local_activation_unconfirmed" || got.Target == nil || got.Target.DurableActivation.Status != edgegroupfront.DurableActivationDiffers ||
			got.PublicRoutes != nil || frontReads != 2 || routeReads.Load() != 0 {
			t.Fatalf("mismatched durable activation cannot enable public probes: %+v", got)
		}
	default:
		if got.Status != "node_local_live_activation_matches" || got.Target == nil || got.Target.Front.UID != string(fixture.front.UID) ||
			got.Target.Worker.UID != string(fixture.worker.UID) || len(got.Target.Endpoints) != 1 || got.PublicRoutes == nil ||
			frontReads != 2 || routeReads.Load() != 2 || sliceReads != 3 {
			t.Fatalf("unexpected live serving observation: %+v", got)
		}
		if name == "live stale route proof" {
			if got.PublicRoutes.Status != "public_route_proof_unavailable" || len(got.PublicRoutes.Probes) != 0 {
				t.Fatalf("expired route receipt retained: %+v", got.PublicRoutes)
			}
		} else if got.PublicRoutes.Status != "public_routes_match_committed_bundle" || len(got.PublicRoutes.Probes) != 2 {
			t.Fatalf("expected complete positive route observations: %+v", got.PublicRoutes)
		}
	}
}
