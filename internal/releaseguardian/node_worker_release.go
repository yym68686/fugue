package releaseguardian

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strconv"
	"strings"

	"fugue/internal/declarativerelease"
	"fugue/internal/edgegroupfront"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	netv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/validation"
)

// VerifyNodeWorkerClaimArtifact checks the artifact while the group component
// Lease and the group authority Lease are held. A different fixed component
// must prove a single-node release, whose writer uses those same leases.
func (store *AuthorityStore) VerifyNodeWorkerClaimArtifact(ctx context.Context, j edgegroupfront.NodeWorkerJournal, pod corev1.Pod, group NodeWorkerComponent, independentFront *corev1.Pod) error {
	nodeOnly := j.FixedTransport && j.CandidateComponent != group.Component
	return store.verifyNodeWorkerArtifact(ctx, j, pod, nodeOnly, independentFront)
}

// VerifyNodeWorkerArtifact binds the live candidate to its monitored release.
func (store *AuthorityStore) VerifyNodeWorkerArtifact(ctx context.Context, j edgegroupfront.NodeWorkerJournal, pod corev1.Pod, independentFront *corev1.Pod) error {
	return store.verifyNodeWorkerArtifact(ctx, j, pod, false, independentFront)
}

func (store *AuthorityStore) verifyNodeWorkerArtifact(ctx context.Context, j edgegroupfront.NodeWorkerJournal, pod corev1.Pod, requireNodeOnly bool, independentFront *corev1.Pod) error {
	reject := errors.New("candidate Worker is not the independently released, monitored replica")
	if !componentPattern.MatchString(j.CandidateComponent) || pod.Namespace != store.namespace ||
		pod.Spec.NodeName != j.Recipient.Node || string(pod.UID) != j.CandidateWorkerUID ||
		pod.Annotations["fugue.pro/source-commit"] != j.Candidate.WorkerSourceCommit {
		return reject
	}
	if j.FixedTransport {
		return store.verifyFixedNodeWorkerArtifact(ctx, j, pod, requireNodeOnly, independentFront)
	}
	if pod.Labels["fugue.io/edge-node"] != j.Recipient.Node {
		return reject
	}
	read := &KubeStore{client: store.client}
	target := TargetConfig{Namespace: store.namespace, MonitorComponent: j.CandidateComponent}
	record, err := read.loadStableMonitorMap(ctx, target)
	if err != nil || record.UID == "" || record.ResourceVersion == "" || record.DeletionTimestamp != nil {
		return errors.Join(reject, err)
	}
	plan, artifact, prepared, monitor, _, _, err := decodeStableRecord(record.Data)
	if err != nil {
		return errors.Join(reject, err)
	}
	release, found := releaseForComponent(plan, j.CandidateComponent)
	workload := release.Workload
	if !found || workload.Kind != "Deployment" || workload.Namespace != store.namespace || workload.Container != "edge" ||
		workload.Replicas != 1 || workload.RolloutMode != "recreate" || monitor.Component != j.CandidateComponent ||
		artifact.Component != j.CandidateComponent || artifact.ReceiptDigest != j.ReleaseDigest ||
		artifact.OCIRevision != j.Candidate.WorkerSourceCommit || artifact.TopDigest != j.Candidate.WorkerImageDigest ||
		artifact.ImmutableRef != release.Artifact.Repository+"@"+j.Candidate.WorkerImageDigest || prepared.Forward.ImageRef != artifact.ImmutableRef {
		return reject
	}
	rsOwner := metav1.GetControllerOf(&pod)
	if rsOwner == nil || rsOwner.Kind != "ReplicaSet" || rsOwner.UID == "" {
		return reject
	}
	apps := store.client.AppsV1()
	rs, err := apps.ReplicaSets(store.namespace).Get(ctx, rsOwner.Name, metav1.GetOptions{})
	if err != nil || rs.UID != rsOwner.UID || rs.DeletionTimestamp != nil || rs.Spec.Replicas == nil || *rs.Spec.Replicas != 1 {
		return errors.Join(reject, err)
	}
	deploymentOwner := metav1.GetControllerOf(rs)
	if deploymentOwner == nil || deploymentOwner.Kind != workload.Kind || deploymentOwner.Name != workload.Name || deploymentOwner.UID == "" {
		return reject
	}
	d, err := apps.Deployments(store.namespace).Get(ctx, workload.Name, metav1.GetOptions{})
	if err != nil || d.UID != deploymentOwner.UID || d.DeletionTimestamp != nil || d.Spec.Replicas == nil ||
		*d.Spec.Replicas != 1 || d.Status.ObservedGeneration != d.Generation || d.Status.Replicas != 1 ||
		d.Status.UpdatedReplicas != 1 || d.Status.AvailableReplicas != 1 || d.Spec.Strategy.Type != "Recreate" ||
		d.Spec.Template.Spec.NodeSelector["fugue.io/edge-node"] != j.Recipient.Node && d.Spec.Template.Spec.NodeSelector["kubernetes.io/hostname"] != j.Recipient.Node ||
		workloadIdentityMatchesDeployment(d, release, prepared.Forward) != nil {
		return errors.Join(reject, err)
	}
	fresh, err := read.loadStableMonitorMap(ctx, target)
	if err != nil || fresh.Name != record.Name || fresh.UID != record.UID || fresh.ResourceVersion != record.ResourceVersion || fresh.DeletionTimestamp != nil {
		return errors.Join(errors.New("candidate Worker stable monitor changed during verification"), err)
	}
	return nil
}

func (store *AuthorityStore) verifyFixedNodeWorkerArtifact(ctx context.Context, j edgegroupfront.NodeWorkerJournal, pod corev1.Pod, requireNodeOnly bool, independentFront *corev1.Pod) error {
	reject := errors.New("fixed Worker is not the exact retained declarative workload revision")
	owner := metav1.GetControllerOf(&pod)
	if owner == nil || owner.Kind != "DaemonSet" || owner.UID == "" || pod.Labels["fugue.io/edge-slot"] != j.Candidate.Slot {
		return reject
	}
	configSHA := pod.Annotations["fugue.pro/production-config-sha"]
	if !shaPattern.MatchString(configSHA) {
		return reject
	}
	matches, err := store.client.CoreV1().ConfigMaps(store.namespace).List(ctx, metav1.ListOptions{
		Limit: 16, LabelSelector: labels.Set{
			"app.kubernetes.io/managed-by": "fugue-declarative-release",
			"fugue.pro/component":          j.CandidateComponent, "fugue.pro/config-sha": configSHA,
		}.String(),
	})
	if err != nil || matches.Continue != "" || len(matches.Items) > 16 {
		return errors.Join(reject, err)
	}
	var rendered appsv1.DaemonSet
	var isolated bool
	for _, object := range matches.Items {
		if object.Immutable == nil || !*object.Immutable || object.UID == "" || object.ResourceVersion == "" || object.DeletionTimestamp != nil ||
			totalConfigMapBytes(object.Data) > maxRecordBytes {
			continue
		}
		plan, artifact, prepared, monitor, forward, _, err := decodeStableRecord(object.Data)
		release, found := releaseForComponent(plan, j.CandidateComponent)
		if err != nil || !found ||
			!fixedWorkerReleaseScope(release, j, owner.Name, pod.Namespace, requireNodeOnly, independentFront) ||
			monitor.Component != j.CandidateComponent || artifact.Component != j.CandidateComponent ||
			object.Name != monitorRecordNameFromDigest(j.CandidateComponent, monitor.RecordDigest) ||
			prepared.Forward.ConfigSHA != configSHA || artifact.ReceiptDigest != j.ReleaseDigest ||
			artifact.OCIRevision != j.Candidate.WorkerSourceCommit || artifact.TopDigest != j.Candidate.WorkerImageDigest ||
			artifact.ImmutableRef != prepared.Forward.ImageRef {
			continue
		}
		resources, err := declarativerelease.DecodeResourceSet(bytes.NewReader(forward))
		if err != nil {
			return errors.Join(reject, err)
		}
		nodeOnly := release.Transition == nil
		for _, object := range resources.Items {
			meta, _ := object["metadata"].(map[string]any)
			if object["kind"] != "DaemonSet" || meta["name"] != owner.Name || meta["namespace"] != pod.Namespace {
				continue
			}
			raw, err := json.Marshal(object)
			if err != nil || rendered.Name != "" || json.Unmarshal(raw, &rendered) != nil ||
				rendered.Spec.Template.Labels["fugue.io/edge-slot"] != j.Candidate.Slot ||
				rendered.Spec.Template.Labels["fugue.io/edge-group-id"] != j.Recipient.Group ||
				rendered.Spec.Template.Annotations["fugue.pro/oci-revision"] != j.Candidate.WorkerSourceCommit ||
				containerImageMatches(rendered.Spec.Template.Spec.Containers, "edge", artifact.ImmutableRef) != nil {
				return reject
			}
			if nodeOnly && !fixedWorkerNodeTemplate(rendered.Spec.Template, j) {
				return reject
			}
			if nodeOnly && len(resources.Items) != 1 {
				if err := store.verifyFixedWorkerIngress(ctx, j, &rendered, resources); err != nil {
					return errors.Join(reject, err)
				}
			}
			isolated = nodeOnly
		}
	}
	if rendered.Name == "" || rendered.Spec.UpdateStrategy.Type != appsv1.OnDeleteDaemonSetStrategyType {
		return errors.Join(reject, errors.New("no matching immutable OnDelete Worker release record"))
	}
	apps := store.client.AppsV1()
	ds, err := apps.DaemonSets(store.namespace).Get(ctx, owner.Name, metav1.GetOptions{})
	if err != nil || ds.UID != owner.UID || ds.DeletionTimestamp != nil || ds.Spec.UpdateStrategy.Type != appsv1.OnDeleteDaemonSetStrategyType {
		return errors.Join(reject, err)
	}
	if isolated && (!fixedWorkerNodeTemplate(ds.Spec.Template, j) || pod.Labels["fugue.io/edge-node"] != j.Recipient.Node ||
		!reflect.DeepEqual(ds.Spec.Selector, rendered.Spec.Selector)) {
		return reject
	}
	revision, err := store.readFixedNodeWorkerRevision(ctx, pod.Labels[appsv1.ControllerRevisionHashLabelKey], owner)
	if err != nil {
		return errors.Join(reject, err)
	}
	var rev struct {
		Spec struct {
			Template corev1.PodTemplateSpec `json:"template"`
		} `json:"spec"`
	}
	if json.Unmarshal(revision.Data.Raw, &rev) != nil || rev.Spec.Template.Labels["fugue.io/edge-slot"] != j.Candidate.Slot ||
		rev.Spec.Template.Annotations["fugue.pro/production-config-sha"] != configSHA {
		return errors.Join(reject, errors.New("ControllerRevision slot or production config differs from the Worker"))
	}
	if isolated && !fixedWorkerNodeTemplate(rev.Spec.Template, j) {
		return reject
	}
	for _, c := range rendered.Spec.Template.Spec.Containers {
		if containerImageMatches(rev.Spec.Template.Spec.Containers, c.Name, c.Image) != nil ||
			containerImageMatches(pod.Spec.Containers, c.Name, c.Image) != nil {
			return errors.Join(reject, errors.New("ControllerRevision or live container image differs from the release record"))
		}
	}
	if isolated {
		for _, c := range rendered.Spec.Template.Spec.InitContainers {
			if containerImageMatches(rev.Spec.Template.Spec.InitContainers, c.Name, c.Image) != nil ||
				containerImageMatches(pod.Spec.InitContainers, c.Name, c.Image) != nil {
				return reject
			}
		}
	}
	return nil
}

// A fixed slot can be individually released after its shared template has
// been excluded from this node. The immutable ordinary release must itself
// name the replacement controller; a cloned live workload is not a receipt.
func fixedWorkerReleaseScope(r declarativerelease.PlanRelease, j edgegroupfront.NodeWorkerJournal, owner, namespace string, requireNodeOnly bool, independentFront *corev1.Pod) bool {
	if t := r.Transition; t != nil {
		return !requireNodeOnly && t.Type == "edge-group-ab" && t.EdgeGroupAB != nil && t.EdgeGroupAB.GroupID == j.Recipient.Group
	}
	w := r.Workload
	if !j.FixedTransport || !(j.FixedRotation || j.OverlapPredecessor || pinnedWorkerPair(j, namespace, independentFront)) {
		return false
	}
	return strings.HasPrefix(r.ComponentID, "edge-worker-") &&
		w.APIVersion == "apps/v1" && w.Kind == "DaemonSet" && w.Name == owner && w.Namespace == namespace &&
		w.Container == "edge" && w.RolloutMode == "on-delete"
}

// A retained, independently witnessed handoff can also use two immutable
// slots. Verify the observed recipient and both physical listeners. No image
// change on either slot is implied by a static transport declaration.
func pinnedWorkerPair(j edgegroupfront.NodeWorkerJournal, namespace string, front *corev1.Pod) bool {
	if front == nil || front.Namespace != namespace || string(front.UID) != j.Recipient.PodUID ||
		front.Spec.NodeName != j.Recipient.Node || front.DeletionTimestamp != nil {
		return false
	}
	for _, c := range front.Spec.Containers {
		if c.Name != "edge-front" {
			continue
		}
		env := make(map[string]corev1.EnvVar)
		for _, v := range c.Env {
			if _, duplicate := env[v.Name]; duplicate {
				return false
			}
			env[v.Name] = v
		}
		host := env["FUGUE_EDGE_FRONT_NODE_HOST"].ValueFrom
		if host == nil || host.FieldRef == nil || host.FieldRef.FieldPath != "status.hostIP" ||
			!j.MatchesPinnedTransport(env["FUGUE_EDGE_FRONT_WORKER_TRANSPORT"].Value) {
			return false
		}
		for _, slot := range []string{"a", "b"} {
			ports := edgegroupfront.FixedWorkerPorts(slot)
			for i, protocol := range []string{"HTTP", "HTTPS"} {
				prefix := "FUGUE_EDGE_FRONT_SLOT_" + strings.ToUpper(slot) + "_" + protocol
				if _, override := env[prefix+"_ADDR"]; override || env[prefix+"_PORT"].Value != strconv.Itoa(int(ports[i])) {
					return false
				}
			}
		}
		return true
	}
	return false
}

func fixedWorkerNodeTemplate(t corev1.PodTemplateSpec, j edgegroupfront.NodeWorkerJournal) bool {
	if t.Spec.HostNetwork || t.Spec.NodeName != "" || t.Spec.NodeSelector["kubernetes.io/hostname"] != j.Recipient.Node ||
		t.Labels["fugue.io/edge-node"] != j.Recipient.Node || t.Labels["fugue.io/edge-group-id"] != j.Recipient.Group ||
		t.Labels["fugue.io/edge-slot"] != j.Candidate.Slot || t.Spec.Affinity == nil || t.Spec.Affinity.NodeAffinity == nil ||
		t.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		return false
	}
	terms := t.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
	if len(terms) != 1 || len(terms[0].MatchFields) != 1 {
		return false
	}
	f := terms[0].MatchFields[0]
	return f.Key == "metadata.name" && f.Operator == corev1.NodeSelectorOpIn && len(f.Values) == 1 && f.Values[0] == j.Recipient.Node
}

func (store *AuthorityStore) readFixedNodeWorkerRevision(ctx context.Context, hash string, owner *metav1.OwnerReference) (*appsv1.ControllerRevision, error) {
	// DaemonSet revision hashes can begin with a digit. Validate the hash as
	// a DNS label before using it as a suffix in the exact object lookup.
	if len(validation.IsDNS1123Label(hash)) != 0 {
		return nil, errors.New("Worker ControllerRevision hash label is invalid")
	}
	revision, err := store.client.AppsV1().ControllerRevisions(store.namespace).Get(ctx, owner.Name+"-"+hash, metav1.GetOptions{})
	if err != nil || revision.UID == "" || revision.ResourceVersion == "" || revision.DeletionTimestamp != nil {
		return nil, errors.Join(errors.New("exact live Worker ControllerRevision is unavailable"), err)
	}
	revisionOwner := metav1.GetControllerOf(revision)
	if revisionOwner == nil || revisionOwner.Kind != owner.Kind || revisionOwner.Name != owner.Name || revisionOwner.UID != owner.UID {
		return nil, errors.New("Worker ControllerRevision does not belong to the exact DaemonSet")
	}
	return revision, nil
}

// An isolated release may carry its own ingress boundary. It cannot add
// another workload, isolate a peer, or grant access outside its declared
// listeners. Recheck the exact policy during claim and before activation.
func (store *AuthorityStore) verifyFixedWorkerIngress(ctx context.Context, j edgegroupfront.NodeWorkerJournal, ds *appsv1.DaemonSet, resources declarativerelease.ResourceSet) error {
	if len(resources.Items) != 2 {
		return errors.New("fixed Worker requires one DaemonSet and at most its own ingress policy")
	}
	obj := resources.Items[0]
	if obj["kind"] == "DaemonSet" {
		obj = resources.Items[1]
	}
	var policy netv1.NetworkPolicy
	raw, err := json.Marshal(obj)
	if err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&policy); err != nil {
		return err
	}
	if policy.APIVersion != "networking.k8s.io/v1" || policy.Kind != "NetworkPolicy" || policy.Name != ds.Name ||
		policy.Namespace != ds.Namespace || ds.Spec.Selector == nil || !reflect.DeepEqual(*ds.Spec.Selector, policy.Spec.PodSelector) {
		return errors.New("fixed Worker policy must select exactly its own DaemonSet")
	}
	if err := validateFixedWorkerIngress(policy.Spec, j); err != nil {
		return err
	}
	live, err := store.client.NetworkingV1().NetworkPolicies(ds.Namespace).Get(ctx, policy.Name, metav1.GetOptions{})
	if err != nil {
		return errors.Join(errors.New("cannot observe fixed Worker ingress"), err)
	}
	if live.UID == "" || live.ResourceVersion == "" || live.DeletionTimestamp != nil || !reflect.DeepEqual(live.Spec, policy.Spec) {
		return errors.New("live fixed Worker policy differs from the immutable release")
	}
	for _, key := range []string{"fugue.pro/production-config-sha", "fugue.pro/release-plan-digest", "fugue.pro/artifact-receipt-digest"} {
		value := ds.Annotations[key]
		if value == "" || policy.Annotations[key] != value || live.Annotations[key] != value {
			return errors.New("fixed Worker policy release identity changed")
		}
	}
	return nil
}

func validateFixedWorkerIngress(spec netv1.NetworkPolicySpec, j edgegroupfront.NodeWorkerJournal) error {
	const component = "app.kubernetes.io/component"
	scope := spec.PodSelector.MatchLabels
	if len(spec.PodSelector.MatchExpressions) != 0 || scope[component] != j.CandidateComponent ||
		scope["fugue.io/edge-node"] != j.Recipient.Node || scope["fugue.io/edge-group-id"] != j.Recipient.Group ||
		scope["fugue.io/edge-slot"] != j.Candidate.Slot || len(spec.PolicyTypes) != 1 || spec.PolicyTypes[0] != netv1.PolicyTypeIngress ||
		len(spec.Egress) != 0 || len(spec.Ingress) == 0 {
		return errors.New("invalid fixed Worker ingress scope")
	}
	ports := edgegroupfront.FixedWorkerPorts(j.Candidate.Slot)
	if !j.FixedTransport || ports[0] == 0 {
		return errors.New("fixed Worker policy requires a physical slot")
	}
	for _, rule := range spec.Ingress {
		if len(rule.From) == 0 || len(rule.Ports) == 0 {
			return errors.New("unbounded fixed Worker ingress")
		}
		for _, peer := range rule.From {
			if peer.NamespaceSelector != nil || peer.IPBlock != nil || peer.PodSelector == nil ||
				peer.PodSelector.MatchLabels[component] == "" || len(peer.PodSelector.MatchExpressions) != 0 {
				return errors.New("fixed Worker ingress requires a local component selector")
			}
		}
		for _, p := range rule.Ports {
			if p.Protocol == nil || *p.Protocol != corev1.ProtocolTCP || p.Port == nil || p.Port.Type != intstr.Int || p.EndPort != nil {
				return errors.New("fixed Worker ingress requires a single numeric TCP port")
			}
			switch p.Port.IntVal {
			case 7832, int32(ports[0]), int32(ports[1]):
			default:
				return errors.New("fixed Worker ingress port outside slot")
			}
		}
	}
	return nil
}
