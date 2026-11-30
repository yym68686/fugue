package releaseguardian

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync"

	"fugue/internal/edgegroupfront"
	"fugue/internal/model/edgecohort"
	"fugue/internal/productioncontrol"
	"fugue/internal/releaseguardian/participation"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/kubernetes"
)

const (
	recoveryGroupLabel = "fugue.io/edge-group-id"
	recoveryEdgeRole   = "fugue.io/role.edge"
	maxRecoveryPods    = 400
)

type recoveryCapture struct {
	report    participation.RecoveryObservation
	workloads [2]participation.ObjectVersion
}

// ObserveParticipationRecovery compares two recovery snapshots without
// taking a mutation lease. Historical node-local records do not prove serving.
func ObserveParticipationRecovery(ctx context.Context, kube kubernetes.Interface, namespace string,
	member productioncontrol.ParticipationMember, baseline participation.MemberObservation) (participation.RecoveryObservation, error) {
	return observeParticipationRecovery(ctx, kube, namespace, member, baseline, nil, nil)
}

func observeParticipationRecovery(ctx context.Context, kube kubernetes.Interface, namespace string,
	member productioncontrol.ParticipationMember, baseline participation.MemberObservation, probe participationFrontProbe,
	routeProbe participationRouteProbe) (participation.RecoveryObservation, error) {
	store, err := NewAuthorityStore(kube, namespace)
	if err != nil {
		return participation.RecoveryObservation{}, err
	}
	if baseline.Node.Name != member.Node || baseline.Node.UID != member.NodeUID || baseline.Readiness != corev1.ConditionTrue {
		return participation.RecoveryObservation{}, errors.New("recovery requires the exact Ready participation Node")
	}
	first, err := readRecovery(ctx, store, member, baseline, probe)
	if err != nil {
		return participation.RecoveryObservation{}, err
	}
	var routes *participation.RecoveryRouteObservations
	if routeProbe != nil && baseline.DNSObserved {
		routes = observeParticipationRoutes(ctx, member, baseline.Service, first.report, routeProbe)
	}
	second, err := readRecovery(ctx, store, member, baseline, probe)
	if err != nil {
		return participation.RecoveryObservation{}, err
	}
	if !reflect.DeepEqual(first, second) {
		return participation.RecoveryObservation{}, errors.New("recovery objects changed during observation")
	}
	if second.report.NodeHistory != nil {
		if target := second.report.Target; target != nil {
			// Recheck the full selector and listener binding after the last
			// HTTP read, not just that the two original Pods still exist.
			pair, err := store.readNodeRecoveryPair(ctx, member, baseline.Node, second.report.NodeHistory)
			if err != nil || pair == nil || pair.report.Front != target.Front || pair.report.Worker != target.Worker ||
				!slices.Equal(pair.report.Endpoints, target.Endpoints) {
				return participation.RecoveryObservation{}, errors.New("node-local live binding changed during the Front observation")
			}
			local, err := store.NodeWorkerMode(ctx, member.Group)
			if err != nil || !local {
				return participation.RecoveryObservation{}, errors.New("node-local Worker mode changed during the Front observation")
			}
			history, err := store.observeNodeRecoveryHistory(ctx, member, baseline)
			if err != nil || !reflect.DeepEqual(history, second.report.NodeHistory) {
				return participation.RecoveryObservation{}, errors.New("node-local authority changed during the Front observation")
			}
		}
		if err := store.CheckNodeWorkerShadowFence(ctx, member.Group); err != nil {
			return participation.RecoveryObservation{}, errors.New("node-local recovery fence changed during observation")
		}
	}
	if probe != nil && second.report.GroupHead != nil {
		for _, pair := range []*participation.RecoveryPodPair{second.report.Target, second.report.Reference} {
			if pair != nil && pair.FrontSelection != "" {
				if err := verifyProbedRecoveryPair(ctx, store, pair); err != nil {
					return participation.RecoveryObservation{}, err
				}
			}
		}
		if err := store.CheckNodeWorkerShadowFence(ctx, member.Group); err != nil {
			return participation.RecoveryObservation{}, errors.New("group recovery fence changed during the Front observation")
		}
		local, err := store.NodeWorkerMode(ctx, member.Group)
		if err != nil || local {
			return participation.RecoveryObservation{}, errors.New("group Worker mode changed during the Front observation")
		}
		head, uid, rv, err := store.LoadCurrent(ctx, member.Group)
		owner := second.report.GroupHead.Owner
		if err != nil || string(uid) != owner.UID || rv != owner.ResourceVersion || head.CurrentRecordDigest != second.report.GroupHead.Current.RecordDigest {
			return participation.RecoveryObservation{}, errors.New("group recovery authority changed during the Front observation")
		}
	}
	second.report.PublicRoutes = routes
	return second.report, nil
}

func readRecovery(ctx context.Context, store *AuthorityStore, member productioncontrol.ParticipationMember,
	baseline participation.MemberObservation, probe participationFrontProbe) (recoveryCapture, error) {
	var capture recoveryCapture
	report := &capture.report
	if err := store.CheckNodeWorkerShadowFence(ctx, member.Group); err != nil {
		return capture, errors.New("group recovery fence is occupied or unavailable")
	}
	local, err := store.NodeWorkerMode(ctx, member.Group)
	if err != nil {
		return capture, errors.New("node-local Worker mode cannot be observed")
	}
	if local {
		report.Status = "node_local_recovery_evidence_required"
		if baseline.Service == nil {
			return capture, nil
		}
		report.NodeHistory, err = store.observeNodeRecoveryHistory(ctx, member, baseline)
		if err != nil || report.NodeHistory == nil {
			return capture, err
		}
		report.Status = "node_local_terminal_history_matches"
		if probe == nil {
			return capture, nil
		}
		history := report.NodeHistory
		pair, err := store.readNodeRecoveryPair(ctx, member, baseline.Node, history)
		report.Status = "node_local_runtime_binding_unavailable"
		if err != nil || pair == nil {
			return capture, err
		}
		pair.report.FrontSelection, pair.report.DurableActivation = probe(ctx, pair.front, pair.worker, history.Worker)
		report.Target = &pair.report
		report.Status = "node_local_activation_unconfirmed"
		disk := pair.report.DurableActivation
		if disk.Status == edgegroupfront.DurableActivationMatched &&
			(disk.Group != member.Group || disk.Digest != history.ActivationDigest || !disk.UpdatedAt.Equal(history.ActivatedAt)) {
			pair.report.DurableActivation = edgegroupfront.DurableActivationObservation{Status: edgegroupfront.DurableActivationDiffers}
		}
		if pair.report.FrontSelection == frontMatchesCommitted && pair.report.DurableActivation.Status == edgegroupfront.DurableActivationMatched {
			report.Status = "node_local_live_activation_matches"
		}
		return capture, nil
	}
	head, uid, rv, err := store.LoadCurrent(ctx, member.Group)
	if err != nil || head.CurrentFrontGeneration == 0 {
		return capture, errors.New("group recovery committed authority is unavailable or lacks Front/Worker identity")
	}
	report.GroupHead = &participation.RecoveryGroupHead{
		Owner: participation.ObjectVersion{Name: currentAuthorityName(member.Group), UID: string(uid), ResourceVersion: rv},
		Epoch: head.AuthorityEpoch,
		Current: participation.RecoveryWorkerAuthority{
			RecordDigest: head.CurrentRecordDigest, Slot: string(head.CurrentWorkerSlot),
			FrontGeneration: head.CurrentFrontGeneration, BundleGeneration: head.CurrentBundleGeneration,
			Source: head.CurrentWorkerSourceSHA, ImageDigest: head.CurrentWorkerImageDigest,
		},
	}
	if head.PreviousRecordDigest != "" {
		report.GroupHead.Previous = &participation.RecoveryWorkerAuthority{
			RecordDigest: head.PreviousRecordDigest, Slot: string(head.PreviousWorkerSlot),
			FrontGeneration: head.PreviousFrontGeneration, BundleGeneration: head.PreviousBundleGeneration,
			Source: head.PreviousWorkerSourceSHA, ImageDigest: head.PreviousWorkerImageDigest,
		}
	}

	selector := labels.Set{recoveryGroupLabel: member.Group}.String()
	refs, err := readRecoveryReferences(ctx, store, baseline, member.Group, selector)
	if err != nil {
		return capture, err
	}
	worker := member.Workers.A
	if head.CurrentWorkerSlot == AuthoritySlotB {
		worker = member.Workers.B
	}
	for i, name := range []string{member.Front, worker} {
		workload, err := store.client.AppsV1().DaemonSets(store.namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil || !liveRecoveryObject(workload, store.namespace, name) ||
			workload.Spec.UpdateStrategy.Type != appsv1.OnDeleteDaemonSetStrategyType ||
			workload.Spec.Template.Labels[recoveryGroupLabel] != member.Group {
			return capture, errors.New("group recovery Front or Worker DaemonSet ownership is unavailable")
		}
		capture.workloads[i] = recoveryObjectVersion(workload)
	}
	if capture.workloads[0].UID == capture.workloads[1].UID {
		return capture, errors.New("group recovery Front and Worker ownership is ambiguous")
	}
	pods, err := store.client.CoreV1().Pods(store.namespace).List(ctx, metav1.ListOptions{LabelSelector: selector, Limit: maxRecoveryPods + 1})
	if err != nil || pods.Continue != "" || pods.ResourceVersion == "" || len(pods.Items) > maxRecoveryPods {
		return capture, errors.New("group recovery Pod inventory is incomplete")
	}
	target := recoveryPair(pods.Items, baseline.Node, store.namespace, member.Group, capture.workloads, report.GroupHead.Current)
	if target != nil {
		report.Target = &target.report
	}
	report.Status = "no_ready_unheld_reference"
	if len(refs) > 0 {
		report.Status = "no_reference_running_committed_worker"
	}
	for _, ref := range refs {
		pair := recoveryPair(pods.Items, ref, store.namespace, member.Group, capture.workloads, report.GroupHead.Current)
		if pair != nil && pair.report.WorkerCommitted {
			report.Reference = &pair.report
			if probe != nil {
				var checks sync.WaitGroup
				checks.Go(func() {
					pair.report.FrontSelection, pair.report.DurableActivation = probe(ctx, pair.front, pair.worker, report.GroupHead.Current)
				})
				if target != nil {
					checks.Go(func() {
						target.report.FrontSelection, target.report.DurableActivation = probe(ctx, target.front, target.worker, report.GroupHead.Current)
						if target.report.FrontSelection == frontMatchesCommitted && !target.report.WorkerCommitted {
							target.report.FrontSelection = frontSelectionDiffers
							target.report.DurableActivation = edgegroupfront.DurableActivationObservation{}
						}
					})
				}
				checks.Wait()
			}
			report.Status = "target_pod_pair_unavailable"
			if report.Target != nil {
				report.Status = "target_worker_differs_from_committed_authority"
				if report.Target.WorkerCommitted {
					report.Status = "group_worker_code_matches"
				}
			}
			break
		}
	}
	return capture, nil
}

func verifyProbedRecoveryPair(ctx context.Context, store *AuthorityStore, pair *participation.RecoveryPodPair) error {
	core := store.client.CoreV1()
	node, err := core.Nodes().Get(ctx, pair.Node.Name, metav1.GetOptions{})
	if err != nil || !liveRecoveryObject(node, "", pair.Node.Name) || recoveryObjectVersion(node) != pair.Node {
		return errors.New("group recovery Node changed during the Front observation")
	}
	for _, version := range []participation.ObjectVersion{pair.Front, pair.Worker} {
		pod, err := core.Pods(store.namespace).Get(ctx, version.Name, metav1.GetOptions{})
		if err != nil || !liveRecoveryObject(pod, store.namespace, version.Name) ||
			recoveryObjectVersion(pod) != version || pod.Spec.NodeName != node.Name {
			return errors.New("group recovery Pod changed during the Front observation")
		}
	}
	return nil
}

func readRecoveryReferences(ctx context.Context, store *AuthorityStore, baseline participation.MemberObservation, group, selector string) ([]participation.ObjectVersion, error) {
	opts := metav1.ListOptions{LabelSelector: selector, Limit: 1001}
	nodes, err := store.client.CoreV1().Nodes().List(ctx, opts)
	if err != nil || nodes.Continue != "" || nodes.ResourceVersion == "" || len(nodes.Items) >= int(opts.Limit) {
		return nil, errors.New("group recovery Node inventory is incomplete")
	}
	expected := make(map[string]participation.ObjectVersion, len(baseline.Nodes))
	for _, node := range baseline.Nodes {
		expected[node.Name] = node
	}
	if expected[baseline.Node.Name] != baseline.Node || len(expected) != len(baseline.Nodes) {
		return nil, errors.New("group recovery phase observation has no unique target Node")
	}
	var refs []participation.ObjectVersion
	for i := range nodes.Items {
		node := &nodes.Items[i]
		if node.Labels[recoveryEdgeRole] != "true" {
			continue
		}
		version, found := expected[node.Name]
		if !found || node.Labels[recoveryGroupLabel] != group || !liveRecoveryObject(node, "", node.Name) || recoveryObjectVersion(node) != version {
			return nil, errors.New("group recovery Node identity changed since the phase observation")
		}
		delete(expected, node.Name)
		if version == baseline.Node && !readyRecoveryNode(node) {
			return nil, errors.New("group recovery target is no longer Ready")
		}
		_, held := node.Annotations[edgecohort.ReleaseHoldAnnotation]
		if version != baseline.Node && !held && node.Labels["fugue.io/schedulable"] != "false" &&
			node.Labels["fugue.io/edge-enrollment-phase"] != "preparing" && readyRecoveryNode(node) {
			refs = append(refs, version)
		}
	}
	if len(expected) != 0 {
		return nil, errors.New("group recovery Node inventory changed since the phase observation")
	}
	slices.SortFunc(refs, func(a, b participation.ObjectVersion) int { return strings.Compare(a.Name, b.Name) })
	return refs, nil
}

func readyRecoveryNode(node *corev1.Node) bool {
	ready := false
	for _, condition := range node.Status.Conditions {
		if condition.Type != corev1.NodeReady {
			continue
		}
		if ready || condition.Status != corev1.ConditionTrue {
			return false
		}
		ready = true
	}
	return ready
}

func recoveryPair(pods []corev1.Pod, node participation.ObjectVersion, namespace, group string,
	workloads [2]participation.ObjectVersion, current participation.RecoveryWorkerAuthority) *groupRecoveryPair {
	var pair [2]*corev1.Pod
	for i := range pods {
		pod := &pods[i]
		if pod.Spec.NodeName != node.Name || pod.DeletionTimestamp != nil {
			continue
		}
		owner := metav1.GetControllerOfNoCopy(pod)
		if owner == nil || owner.APIVersion != "apps/v1" || owner.Kind != "DaemonSet" {
			continue
		}
		for slot, workload := range workloads {
			if owner.Name != workload.Name || string(owner.UID) != workload.UID {
				continue
			}
			if pair[slot] != nil || !liveRecoveryObject(pod, namespace, pod.Name) || pod.Labels[recoveryGroupLabel] != group ||
				!hasOneRecoveryController(pod) {
				return nil
			}
			pair[slot] = pod
		}
	}
	front, worker := pair[0], pair[1]
	if front == nil || worker == nil || front.UID == worker.UID || front.Status.Phase != corev1.PodRunning ||
		worker.Status.Phase != corev1.PodRunning || !podReady(*front) || !podReady(*worker) {
		return nil
	}
	result := participation.RecoveryPodPair{Node: node, Front: recoveryObjectVersion(front), Worker: recoveryObjectVersion(worker)}
	source := worker.Annotations["fugue.pro/source-commit"]
	if shaPattern.MatchString(source) {
		result.WorkerSource = source
	}
	for _, status := range worker.Status.ContainerStatuses {
		if status.Name == "edge" {
			_, actual, hasDigest := strings.Cut(status.ImageID, "@")
			if hasDigest && digestPattern.MatchString(actual) {
				result.WorkerRuntimeDigest = actual
			}
			break
		}
	}
	if worker.Labels["fugue.io/edge-slot"] != current.Slot || result.WorkerSource != current.Source {
		return &groupRecoveryPair{report: result, front: front, worker: worker}
	}
	for _, container := range worker.Spec.Containers {
		if container.Name == "edge" {
			repo, dgst, ok := strings.Cut(container.Image, "@")
			result.WorkerCommitted = ok && repo != "" && dgst == current.ImageDigest && result.WorkerRuntimeDigest == current.ImageDigest &&
				heldEdgeContainerMatches(worker.Status.ContainerStatuses, container.Name, container.Image, false)
			break
		}
	}
	return &groupRecoveryPair{report: result, front: front, worker: worker}
}

type groupRecoveryPair struct {
	report        participation.RecoveryPodPair
	front, worker *corev1.Pod
}

func hasOneRecoveryController(pod *corev1.Pod) bool {
	n := 0
	for _, owner := range pod.OwnerReferences {
		if owner.Controller != nil && *owner.Controller {
			n++
		}
	}
	return n == 1
}

func liveRecoveryObject(m metav1.Object, namespace, name string) bool {
	return name != "" && m.GetName() == name && m.GetNamespace() == namespace &&
		m.GetUID() != "" && m.GetResourceVersion() != "" && m.GetDeletionTimestamp() == nil
}

func recoveryObjectVersion(m metav1.Object) participation.ObjectVersion {
	return participation.ObjectVersion{Name: m.GetName(), UID: string(m.GetUID()), ResourceVersion: m.GetResourceVersion()}
}
