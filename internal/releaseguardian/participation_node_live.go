package releaseguardian

import (
	"context"
	"errors"
	"net/netip"
	"path"
	"slices"
	"strings"

	"fugue/internal/edgegroupfront"
	"fugue/internal/productioncontrol"
	"fugue/internal/releaseguardian/participation"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
)

// readNodeRecoveryPair observes the live binding of a historical handoff.
// A replaced Worker process is not proven by the prior handoff receipt.
func (store *AuthorityStore) readNodeRecoveryPair(ctx context.Context, member productioncontrol.ParticipationMember,
	node participation.ObjectVersion, history *participation.RecoveryNodeHistory) (*groupRecoveryPair, error) {
	core := store.client.CoreV1()
	ns := store.namespace
	service, err := core.Services(ns).Get(ctx, history.Service.Object.Name, metav1.GetOptions{})
	if err != nil || !liveRecoveryObject(service, ns, history.Service.Object.Name) || recoveryObjectVersion(service) != history.Service.Object {
		return nil, errors.New("node-local serving Service changed during live observation")
	}
	if service.Spec.Selector["fugue.io/edge-node"] != member.Node || service.Spec.Type != corev1.ServiceTypeClusterIP ||
		service.Spec.ExternalTrafficPolicy != corev1.ServiceExternalTrafficPolicyLocal || service.Spec.PublishNotReadyAddresses ||
		len(service.Spec.ExternalIPs) != 1 || service.Spec.ExternalIPs[0] != history.Service.Address {
		return nil, errors.New("node-local serving Service has an unexpected live binding")
	}
	selector, err := labels.ValidatedSelectorFromSet(labels.Set(service.Spec.Selector))
	if err != nil {
		return nil, errors.New("invalid node-local serving selector")
	}
	selected, err := core.Pods(ns).List(ctx, metav1.ListOptions{LabelSelector: selector.String(), Limit: maxRecoveryPods + 1})
	if err != nil || selected.Continue != "" || selected.ResourceVersion == "" || len(selected.Items) > maxRecoveryPods {
		return nil, errors.New("node-local Front inventory is incomplete")
	}
	if len(selected.Items) != 1 {
		return nil, nil
	}
	front := &selected.Items[0]
	if !selector.Matches(labels.Set(front.Labels)) || !liveRecoveryObject(front, ns, front.Name) ||
		front.Spec.NodeName != member.Node || front.Labels[recoveryGroupLabel] != member.Group ||
		front.Labels["fugue.io/edge-node"] != member.Node || front.Status.Phase != corev1.PodRunning ||
		!podReady(*front) || !runningRecoveryContainer(front, "edge-front") || front.Spec.HostNetwork {
		return nil, nil
	}
	host, err := netip.ParseAddr(front.Status.HostIP)
	if err != nil || host.Zone() != "" || host.String() != history.Service.Address || !host.IsGlobalUnicast() {
		return nil, nil
	}
	endpoints, err := store.client.DiscoveryV1().EndpointSlices(ns).List(ctx, metav1.ListOptions{
		LabelSelector: labels.Set{discoveryv1.LabelServiceName: service.Name}.String(), Limit: maxRecoveryPods + 1})
	if err != nil || endpoints.ResourceVersion == "" || endpoints.Continue != "" || len(endpoints.Items) > maxRecoveryPods {
		return nil, errors.New("node-local EndpointSlice inventory is incomplete")
	}
	if !NodeWorkerEndpointsMatch(*service, *front, endpoints.Items, true) {
		return nil, nil
	}
	versions := make([]participation.ObjectVersion, 0, len(endpoints.Items))
	for i := range endpoints.Items {
		slice := &endpoints.Items[i]
		if !liveRecoveryObject(slice, ns, slice.Name) {
			return nil, nil
		}
		versions = append(versions, recoveryObjectVersion(slice))
	}
	slices.SortFunc(versions, func(a, b participation.ObjectVersion) int { return strings.Compare(a.Name, b.Name) })

	local, err := core.Pods(ns).List(ctx, metav1.ListOptions{
		FieldSelector: fields.OneTermEqualSelector("spec.nodeName", member.Node).String(), Limit: maxRecoveryPods + 1})
	if err != nil || local.ResourceVersion == "" || local.Continue != "" || len(local.Items) > maxRecoveryPods {
		return nil, errors.New("node-local Worker inventory is incomplete")
	}
	var worker *corev1.Pod
	var frontFound bool
	for i := range local.Items {
		pod := &local.Items[i]
		if pod.Spec.NodeName != member.Node {
			continue
		}
		if pod.UID == front.UID {
			if frontFound || recoveryObjectVersion(pod) != recoveryObjectVersion(front) {
				return nil, errors.New("node-local Front changed between inventories")
			}
			frontFound = true
		}
		if pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded {
			continue
		}
		for _, c := range pod.Spec.Containers {
			for _, port := range c.Ports {
				if port.HostPort != int32(history.ListenerPort) || port.Protocol != "" && port.Protocol != corev1.ProtocolTCP {
					continue
				}
				if port.HostIP != "" {
					bind, err := netip.ParseAddr(port.HostIP)
					if err != nil {
						return nil, nil
					}
					if bind != host && !(bind.IsUnspecified() && bind.Is4() == host.Is4()) {
						continue
					}
				}
				if worker != nil || string(pod.UID) != history.WorkerPodUID || c.Name != "caddy" ||
					port.Name != "https-slot" || port.ContainerPort != port.HostPort {
					return nil, nil
				}
				worker = pod
			}
		}
	}
	if !frontFound || worker == nil || !liveRecoveryObject(worker, ns, worker.Name) || worker.UID == front.UID ||
		worker.Status.Phase != corev1.PodRunning || !podReady(*worker) || worker.Status.HostIP != front.Status.HostIP ||
		worker.Labels[recoveryGroupLabel] != member.Group || worker.Labels["fugue.io/edge-slot"] != history.Worker.Slot ||
		worker.Annotations["fugue.pro/source-commit"] != history.Worker.Source {
		return nil, nil
	}
	mount := recoveryActivationMount(front, "edge-front", false)
	if mount == "" || recoveryActivationMount(worker, "edge", true) != mount {
		return nil, nil
	}
	if !runningRecoveryContainer(worker, "edge") || !runningRecoveryContainer(worker, "caddy") {
		return nil, nil
	}
	var edgeID, caddyID string
	for _, status := range worker.Status.ContainerStatuses {
		switch status.Name {
		case "edge":
			edgeID = status.ContainerID
		case "caddy":
			caddyID = status.ContainerID
		}
	}
	if edgeID == caddyID || edgegroupfront.NodeWorkerProcessDigest(edgeID, caddyID) != history.WorkerProcess {
		return nil, nil
	}
	var matches bool
	for _, c := range worker.Spec.Containers {
		if c.Name == "edge" {
			repo, pinned, ok := strings.Cut(c.Image, "@")
			if matches || !ok || repo == "" || pinned != history.Worker.ImageDigest ||
				!heldEdgeContainerMatches(worker.Status.ContainerStatuses, c.Name, c.Image, false) {
				return nil, nil
			}
			matches = true
		}
	}
	if !matches {
		return nil, nil
	}
	return &groupRecoveryPair{front: front, worker: worker, report: participation.RecoveryPodPair{
		Node: node, Front: recoveryObjectVersion(front), Worker: recoveryObjectVersion(worker),
		Endpoints: versions, WorkerSource: history.Worker.Source, WorkerRuntimeDigest: history.Worker.ImageDigest,
		WorkerCommitted: true,
	}}, nil
}

func recoveryActivationMount(pod *corev1.Pod, container string, readOnly bool) string {
	var found string
	for _, c := range pod.Spec.Containers {
		if c.Name != container {
			continue
		}
		for _, mount := range c.VolumeMounts {
			if mount.MountPath != path.Dir(edgegroupfront.NativeStatePath) {
				continue
			}
			if found != "" || mount.ReadOnly != readOnly || mount.SubPath != "" || mount.SubPathExpr != "" {
				return ""
			}
			for _, volume := range pod.Spec.Volumes {
				if volume.Name != mount.Name {
					continue
				}
				h := volume.HostPath
				if found != "" || h == nil || !path.IsAbs(h.Path) || h.Path != path.Clean(h.Path) || h.Path == "/" {
					return ""
				}
				found = h.Path
			}
			if found == "" {
				return ""
			}
		}
	}
	return found
}
