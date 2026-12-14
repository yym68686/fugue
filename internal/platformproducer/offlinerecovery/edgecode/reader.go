// Package edgecode observes the exact Kubernetes and Guardian identities used
// for recovery. It accepts only a read client and has no authority to mutate.
package edgecode

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"fugue/internal/edgegroupfront"
	"fugue/internal/model"
	"fugue/internal/platformproducer"
	"fugue/internal/releaseguardian"
	"fugue/internal/servingidentity"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
)

type FrontState struct {
	Status    string `json:"status"`
	Slot      string `json:"active_slot"`
	Target    string `json:"https_target"`
	Fence     uint64 `json:"activation_generation"`
	Bundle    string `json:"bundle_generation"`
	Source    string `json:"worker_source_commit"`
	Image     string `json:"worker_image_digest"`
	Authority string `json:"route_authority"`
}

type Reader struct {
	Client    *http.Client
	BaseURL   string
	Token     string
	Namespace string
}

type Authority struct {
	PreviousSlot   string `json:"previousWorkerSlot"`
	PreviousFence  uint64 `json:"previousFrontGeneration"`
	PreviousBundle string `json:"previousBundleGeneration"`
	PreviousSource string `json:"previousWorkerSourceSha"`
	PreviousImage  string `json:"previousWorkerImageDigest"`
	PreviousRecord string `json:"previousRecordDigest"`
	GroupID        string `json:"groupId"`
	Record         string `json:"currentRecordDigest"`
	Slot           string `json:"currentWorkerSlot"`
	Fence          uint64 `json:"currentFrontGeneration"`
	Bundle         string `json:"currentBundleGeneration"`
	Source         string `json:"currentWorkerSourceSha"`
	Image          string `json:"currentWorkerImageDigest"`
}

type Error struct {
	Reason string
	Detail string
	Plan   *model.EdgeCodeRecoveryPlan
}

func (e *Error) Error() string { return e.Reason + ":" + e.Detail }

func observationError(reason, detail string) *Error { return &Error{Reason: reason, Detail: detail} }

// ObserveRecovery also binds the physical proof to the signed recovery hold.
func (r Reader) ObserveRecovery(ctx context.Context, hold platformproducer.OfflineEdge, node model.EdgeNode) (platformproducer.CapacityCodeIdentity, error) {
	code, err := r.Observe(ctx, node, hold.Recovery != nil && hold.Recovery.WorkerTarget != nil)
	if err != nil {
		return code, err
	}
	return BindRecovery(hold, code)
}

func BindRecovery(hold platformproducer.OfflineEdge, code platformproducer.CapacityCodeIdentity) (platformproducer.CapacityCodeIdentity, error) {
	if !code.Valid() || hold.WorkerEnrollment != nil && code.NodeUID != hold.WorkerEnrollment.NodeUID {
		return code, observationError("code_identity_conflict", "node_metadata")
	}
	if hold.Recovery != nil && hold.Recovery.WorkerTarget != nil && !hold.Recovery.WorkerTarget.Matches(code) {
		return code, observationError("code_not_current", "code_binding")
	}
	return code, nil
}

// This read never changes a node, a code-release hold, or a serving artifact.
// The caller captures it on both sides of a signed public transfer. Missing,
// changing, or ambiguous physical ownership keeps the member quarantined.
func (r Reader) Observe(parent context.Context, edge model.EdgeNode, requireRelease bool) (platformproducer.CapacityCodeIdentity, error) {
	return r.observe(parent, edge, requireRelease, nil)
}

// ObserveBusiness returns evidence only after the selected route passes all identity checks.
func (r Reader) ObserveBusiness(ctx context.Context, edge model.EdgeNode, requireRelease bool) (platformproducer.CapacityCodeIdentity, time.Time, error) {
	var success time.Time
	code, err := r.observe(ctx, edge, requireRelease, &success)
	if err != nil || !code.Valid() {
		return code, time.Time{}, err
	}
	return code, success, nil
}

func (r Reader) observe(parent context.Context, edge model.EdgeNode, requireRelease bool, success *time.Time) (platformproducer.CapacityCodeIdentity, error) {
	ctx, cancel := context.WithTimeout(parent, 3*time.Second)
	defer cancel()
	var result platformproducer.CapacityCodeIdentity
	fail := func(reason, detail string) (platformproducer.CapacityCodeIdentity, error) {
		return result, observationError(reason, detail)
	}
	if r.Client == nil || r.BaseURL == "" || r.Namespace == "" {
		return fail("code_observation_unavailable", "cluster_client")
	}
	base := "/api/v1/namespaces/" + url.PathEscape(r.Namespace)
	var node corev1.Node
	var authority corev1.ConfigMap
	var services corev1.ServiceList
	var pods corev1.PodList
	read := func(path string, out any) bool { return r.readMetadata(ctx, path, out) == nil }
	authorityPath := base + "/configmaps/" + url.PathEscape("fugue-current-authority-"+edge.EdgeGroupID)
	var nodeRead, authorityRead bool
	var reads sync.WaitGroup
	reads.Go(func() { nodeRead = read("/api/v1/nodes/"+url.PathEscape(edge.ID), &node) })
	reads.Go(func() { authorityRead = read(authorityPath, &authority) })
	reads.Wait()
	if !nodeRead {
		return fail("code_observation_unavailable", "node_metadata")
	}
	if node.Name != edge.ID || node.UID == "" || node.DeletionTimestamp != nil {
		return fail("code_identity_conflict", "node_metadata")
	}
	if !authorityRead {
		return fail("code_observation_unavailable", "authority_metadata")
	}
	if authority.UID == "" || authority.DeletionTimestamp != nil || authority.Labels["fugue.pro/authority-store"] != "true" {
		return fail("code_identity_conflict", "authority_metadata")
	}
	// Inventory requests cannot select an endpoint until the journal check
	// succeeds. The two journal reads themselves stay ordered.
	var pending, servicesRead, podsRead bool
	var transitionErr error
	reads.Go(func() { pending, transitionErr = r.TransitionPending(ctx, edge.EdgeGroupID, &node) })
	reads.Go(func() { servicesRead = read(base+"/services?limit=256", &services) })
	podQuery := url.Values{"fieldSelector": {"spec.nodeName=" + edge.ID}, "limit": {"256"}}
	reads.Go(func() { podsRead = read(base+"/pods?"+podQuery.Encode(), &pods) })
	reads.Wait()
	if transitionErr != nil {
		return fail("code_observation_unavailable", "transition_journal")
	}
	if pending {
		return fail("code_transition_in_progress", "transition_journal")
	}
	if !servicesRead || services.Continue != "" {
		return fail("code_observation_unavailable", "service_inventory")
	}
	if !podsRead || pods.Continue != "" {
		return fail("code_observation_unavailable", "pod_inventory")
	}
	var current Authority
	if json.Unmarshal([]byte(authority.Data["authority.json"]), &current) != nil || current.GroupID != edge.EdgeGroupID {
		return fail("code_identity_conflict", "authority_metadata")
	}
	service, err := servingidentity.FrontService(services.Items, edge, r.Namespace)
	if err != nil {
		return fail("code_identity_conflict", "public_service")
	}
	front, port, err := servingidentity.FrontPod(*service, pods.Items, edge)
	if err != nil {
		return fail("code_observation_unavailable", "public_front")
	}
	var endpoints discoveryv1.EndpointSliceList
	if !read("/apis/discovery.k8s.io/v1/namespaces/"+url.PathEscape(r.Namespace)+"/endpointslices?"+url.Values{"labelSelector": {discoveryv1.LabelServiceName + "=" + service.Name}, "limit": {"256"}}.Encode(), &endpoints) || endpoints.Continue != "" {
		return fail("code_observation_unavailable", "endpoints")
	}
	if !servingidentity.EndpointsMatch(*service, *front, endpoints.Items, true) {
		return fail("code_identity_conflict", "endpoints")
	}
	var health FrontState
	if r.readJSON(ctx, base+"/pods/"+url.PathEscape(front.Name+":"+strconv.Itoa(port))+"/proxy/healthz", &health, 32<<10, true) != nil {
		return fail("code_observation_unavailable", "front_health")
	}
	if health.Status != "ok" {
		return fail("code_observation_unavailable", "front_health")
	}
	if health.Authority != edgegroupfront.ActivationAuthority {
		return fail("code_identity_conflict", "front_health")
	}
	worker, err := capacityTargetWorker(*front, pods.Items, edge, node, health)
	if err != nil {
		return fail("code_identity_conflict", "worker_target")
	}
	frontImage := ""
	for _, c := range front.Spec.Containers {
		if c.Name == "edge-front" {
			_, frontImage, _ = strings.Cut(c.Image, "@")
		}
	}
	// Bind the observed code to the actual selected Worker first. A stale
	// Front field without a matching running process cannot drive a recovery plan.
	result = platformproducer.CapacityCodeIdentity{NodeUID: string(node.UID), FrontPodUID: string(front.UID), WorkerPodUID: string(worker.UID), ServiceUID: string(service.UID), AuthorityUID: string(authority.UID), AuthorityRecordDigest: current.Record, WorkerSourceSHA: health.Source, WorkerImageDigest: health.Image, FrontImageDigest: frontImage, ProxyImageDigest: runningCapacityImage(*worker, "caddy"), Slot: health.Slot, Fence: health.Fence, Bundle: health.Bundle}
	if !result.Valid() {
		return fail("code_identity_conflict", "code_binding")
	}
	if success != nil {
		at := r.workerBusinessSuccess(ctx, base, worker)
		if at.After(front.CreationTimestamp.Time) {
			*success = at
		}
	}
	var latest corev1.ConfigMap
	if !read(authorityPath, &latest) {
		return fail("code_observation_unavailable", "authority_metadata")
	}
	if latest.UID != authority.UID || latest.ResourceVersion != authority.ResourceVersion || latest.Data["authority.json"] != authority.Data["authority.json"] {
		return fail("code_identity_conflict", "authority_changed")
	}
	observed := model.EdgeCodeRecoveryTarget{Slot: health.Slot, FrontGeneration: health.Fence, BundleGeneration: health.Bundle, WorkerSourceSHA: health.Source, WorkerImageDigest: health.Image}
	local, err := r.nodeWorkerTarget(ctx, base, node, *service, edge.EdgeGroupID)
	if err != nil {
		return fail("code_observation_unavailable", "recovery_history")
	}
	pending, err = r.TransitionPending(ctx, edge.EdgeGroupID, &node)
	if err != nil {
		return fail("code_observation_unavailable", "transition_journal")
	}
	if pending {
		return fail("code_transition_in_progress", "transition_journal")
	}
	if local.journalDigest != "" {
		if observed != local.target {
			return fail("code_not_current", "code_binding")
		}
		result.AuthorityRecordDigest = local.journalDigest
		if requireRelease {
			result.WorkerReleaseDigest = local.releaseDigest
		}
		return result, nil
	}
	if requireRelease {
		return fail("code_not_current", "recovery_history")
	}
	target := model.EdgeCodeRecoveryTarget{Slot: current.Slot, FrontGeneration: current.Fence, BundleGeneration: current.Bundle, WorkerSourceSHA: current.Source, WorkerImageDigest: current.Image}
	var previous *model.EdgeCodeRecoveryTarget
	if platformproducer.ValidDigest(current.PreviousRecord) && current.PreviousRecord != current.Record {
		previous = &model.EdgeCodeRecoveryTarget{Slot: current.PreviousSlot, FrontGeneration: current.PreviousFence, BundleGeneration: current.PreviousBundle, WorkerSourceSHA: current.PreviousSource, WorkerImageDigest: current.PreviousImage}
	}
	plan, planErr := model.PlanEdgeCodeRecovery(current.Record, observed, target, previous)
	if planErr != nil {
		if target.Valid() && observed.FrontGeneration < target.FrontGeneration {
			return fail("code_not_current", "recovery_history")
		}
		return fail("code_identity_conflict", "code_binding")
	}
	if len(plan.Stages) > 0 {
		return result, &Error{Reason: "code_not_current", Detail: "code_binding", Plan: &plan}
	}

	return result, nil
}

func capacityTargetWorker(front corev1.Pod, pods []corev1.Pod, edge model.EdgeNode, node corev1.Node, health FrontState) (*corev1.Pod, error) {
	host, portText, err := net.SplitHostPort(health.Target)
	port, portErr := strconv.Atoi(portText)
	if err != nil || portErr != nil || port < 1 || port > 65535 || net.ParseIP(host) == nil {
		return nil, errors.New("literal Front target required")
	}
	nodeAddress := false
	for _, a := range node.Status.Addresses {
		nodeAddress = nodeAddress || (a.Type == corev1.NodeInternalIP || a.Type == corev1.NodeExternalIP) && a.Address == host
	}
	var selected *corev1.Pod
	for i := range pods {
		pod := &pods[i]
		if pod.Spec.NodeName != edge.ID || pod.Namespace != front.Namespace {
			continue
		}
		addressMatches := pod.Status.PodIP == host
		addressMatches = addressMatches || net.ParseIP(host).IsLoopback() && front.Spec.HostNetwork && pod.Spec.HostNetwork
		// Caddy, not the Edge control process, owns the Worker HTTPS socket.
		targetMatches := false
		for _, c := range pod.Spec.Containers {
			if c.Name != "caddy" {
				continue
			}
			for _, p := range c.Ports {
				hostPortMatches := nodeAddress && p.HostPort == int32(port) && (p.HostIP == "" || p.HostIP == host || p.HostIP == "0.0.0.0" && net.ParseIP(host).To4() != nil || p.HostIP == "::" && net.ParseIP(host).To4() == nil)
				targetMatches = targetMatches || p.Name == "https-slot" && p.Protocol == corev1.ProtocolTCP && (addressMatches && p.ContainerPort == int32(port) || hostPortMatches)
			}
		}
		if !targetMatches {
			continue
		}
		if selected != nil || pod.UID == "" || pod.DeletionTimestamp != nil || !servingidentity.PodReady(*pod) || pod.Labels["fugue.io/edge-group-id"] != edge.EdgeGroupID || pod.Labels["fugue.io/edge-slot"] != health.Slot || pod.Annotations["fugue.pro/source-commit"] != health.Source {
			return nil, errors.New("ambiguous or outdated Front target")
		}
		workerImage, proxyImage := runningCapacityImage(*pod, "edge"), runningCapacityImage(*pod, "caddy")
		if workerImage != health.Image || !platformproducer.ValidDigest(proxyImage) {
			return nil, errors.New("running Worker or Caddy image not verified")
		}
		selected = pod
	}
	if selected == nil {
		return nil, errors.New("Front target has no verified physical Worker")
	}
	return selected, nil
}

func runningCapacityImage(pod corev1.Pod, containerName string) string {
	for _, c := range pod.Spec.Containers {
		if c.Name != containerName {
			continue
		}
		_, digest, found := strings.Cut(c.Image, "@")
		if !found || !platformproducer.ValidDigest(digest) {
			return ""
		}
		for _, status := range pod.Status.ContainerStatuses {
			if status.Name == c.Name && status.Ready && status.State.Running != nil && strings.TrimPrefix(status.ImageID, "docker-pullable://") == c.Image {
				return digest
			}
		}
	}
	return ""
}

var errCapacityMetadataNotFound = errors.New("capacity metadata object not found")

// Either journal name implies an unsettled cohort, including the prepared
// name claimed by Front repair. Only an authenticated not-found proves absence.
func (r Reader) TransitionPending(ctx context.Context, group string, node *corev1.Node) (bool, error) {
	base := "/api/v1/namespaces/" + url.PathEscape(r.Namespace) + "/configmaps/"
	for _, phase := range []string{"prepared", "activated"} {
		var journal corev1.ConfigMap
		err := r.readMetadata(ctx, base+url.PathEscape("fugue-authority-transition-"+phase+"-"+group), &journal)
		if errors.Is(err, errCapacityMetadataNotFound) {
			continue
		}
		if err != nil {
			return false, err
		}
		// An exact immutable node-local handoff cannot change another
		// physical member's selected Worker. Keep whole-group writes and
		// anything unrecognized fenced, including same-name UID conflicts.
		if node == nil || phase != "prepared" || journal.Name != "fugue-authority-transition-prepared-"+group ||
			!capacityGuardianRecord(journal, group, "node-worker-journal", "journal.json") {
			return true, nil
		}
		j, err := edgegroupfront.ReadNodeWorkerJournal([]byte(journal.Data["journal.json"]))
		if err != nil || j.Recipient.Group != group || j.NodeUID == string(node.UID) || j.Recipient.Node == node.Name {
			return true, nil
		}
	}
	if node != nil {
		return r.RetainedWorker(ctx, group, node.Name)
	}
	return false, nil
}

// A committed cutover releases the group writer. Its node remains ineligible
// for recovery or re-enrollment until Guardian has recorded the quiet drain.
func (r Reader) RetainedWorker(ctx context.Context, group, node string) (bool, error) {
	if group == "" || node == "" {
		return false, errors.New("retained Worker lookup requires a group and node")
	}
	name := releaseguardian.NodeWorkerRetainedName(group, node)
	path := "/api/v1/namespaces/" + url.PathEscape(r.Namespace) + "/configmaps/" + name
	var guard corev1.ConfigMap
	err := r.readMetadata(ctx, path, &guard)
	if errors.Is(err, errCapacityMetadataNotFound) {
		return false, nil
	}
	return err == nil, err
}

// Kubernetes metadata is trusted for identity, but every response still has a
// memory bound. Unlike the exact Front health contract, Kubernetes objects may
// contain newer fields that this client does not consume.
func (r Reader) readMetadata(ctx context.Context, path string, out any) error {
	return r.readJSON(ctx, path, out, 8<<20, false)
}

func (r Reader) readJSON(ctx context.Context, path string, out any, limit int64, strict bool) error {
	raw, err := r.readBody(ctx, path, limit, "application/json")
	if err != nil {
		return err
	}
	if !strict {
		return json.Unmarshal(raw, out)
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if err := d.Decode(out); err != nil {
		return err
	}
	if d.Decode(&struct{}{}) != io.EOF {
		return errors.New("unexpected trailing Front observation data")
	}
	return nil
}

func (r Reader) readBody(ctx context.Context, path string, limit int64, accept string) ([]byte, error) {
	if r.Client == nil || r.BaseURL == "" || r.Namespace == "" {
		return nil, errors.New("capacity metadata reader not configured")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.BaseURL+path, nil)
	if err != nil {
		return nil, err
	}
	// In-cluster client-go transports supply their own rotating credentials.
	if r.Token != "" {
		req.Header.Set("Authorization", "Bearer "+r.Token)
	}
	req.Header.Set("Accept", accept)
	httpClient := *r.Client
	httpClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, errCapacityMetadataNotFound
	}
	if resp.StatusCode != http.StatusOK {
		return nil, errors.New("capacity metadata read unavailable")
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil || int64(len(raw)) > limit {
		return nil, errors.New("capacity metadata response exceeds bound")
	}
	return raw, nil
}
