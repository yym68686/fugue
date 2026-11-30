package controller

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"fugue/internal/controller/internal/releaseinventory"
	"fugue/internal/drainprotocol"
	"fugue/internal/model"
	retirement "fugue/internal/releaseretirement/contract"
	"fugue/internal/runtime"
)

type kubeSafeRolloutDrainObserver struct{ service *Service }

var drainDirectHTTPClient = &http.Client{
	Transport: &http.Transport{
		DialContext:           (&net.Dialer{Timeout: 2 * time.Second}).DialContext,
		ResponseHeaderTimeout: 2 * time.Second,
		IdleConnTimeout:       15 * time.Second,
		MaxIdleConns:          16,
	},
	CheckRedirect: refuseDrainRedirect,
	Timeout:       3 * time.Second,
}

func refuseDrainRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

type releaseDrainPod struct {
	Name              string            `json:"name"`
	IP                string            `json:"ip,omitempty"`
	HostNetwork       bool              `json:"host_network,omitempty"`
	UID               string            `json:"uid"`
	ReplicaUID        string            `json:"replica_set_uid"`
	AgentImage        string            `json:"agent_image"`
	Restarts          int               `json:"agent_restarts"`
	Port              int               `json:"agent_port"`
	QuietMS           int64             `json:"quiet_period_ms"`
	AppPorts          []int             `json:"app_ports"`
	Containers        []string          `json:"container_identities"`
	Version           string            `json:"resource_version,omitempty"`
	Node              string            `json:"node,omitempty"`
	NodeUID           string            `json:"node_uid,omitempty"`
	BootID            string            `json:"boot_id,omitempty"`
	StoppedContainers map[string]string `json:"stopped_containers,omitempty"`
}

type releaseDrainWorkload struct {
	RuntimeStopped    bool              `json:"runtime_stopped,omitempty"`
	Unstarted         bool              `json:"unstarted,omitempty"`
	Quiesced          bool              `json:"quiesced,omitempty"`
	DeploymentUID     string            `json:"deployment_uid"`
	DeploymentVersion string            `json:"deployment_version"`
	ServiceVersion    string            `json:"service_version"`
	Generation        int64             `json:"generation"`
	Pods              []releaseDrainPod `json:"pods"`
	ReplicaSets       []string          `json:"replica_set_uids"`
	ReplicaVersions   []string          `json:"replica_set_versions,omitempty"`
}

func (q kubeSafeRolloutDrainObserver) QuerySafeRolloutDrainMetrics(ctx context.Context, app model.App, previous model.AppRelease, since time.Time) (safeRolloutDrainMetrics, error) {
	return q.queryReleaseDrainMetrics(ctx, app, previous, since, false)
}

// The aligned path withdraws one workload, not its still-serving release.
// It must prove the same release now serves through its canonical target.
func (q kubeSafeRolloutDrainObserver) queryReleaseDrainMetrics(ctx context.Context, app model.App, previous model.AppRelease, since time.Time, aligned bool) (safeRolloutDrainMetrics, error) {
	out := safeRolloutDrainMetrics{Source: "kubernetes_pod_drain", Summary: map[string]any{"release_id": previous.ID, "previous_deployment": previous.DeploymentName}}
	s := q.service
	if s == nil || s.Store == nil || !s.Config.KubectlApply {
		return out, fmt.Errorf("release drain observer is not configured")
	}
	expected := previous
	binding := previous.RevisionWorkload
	if binding == nil || binding.Namespace != runtime.NamespaceForTenant(app.TenantID) || binding.DeploymentUID == "" || binding.ServiceUID == "" || binding.ReleaseKey == "" || binding.DeploymentGeneration < 1 ||
		binding.RuntimeID != previous.RuntimeID || !s.migrationImageRefsEquivalent(app, binding.ImageRef, previous.ResolvedImageRef) {
		return out, fmt.Errorf("drain requires an immutable revision workload binding")
	}
	previous.DeploymentName, previous.ServiceName, previous.UpstreamURL = binding.DeploymentName, binding.ServiceName, ""
	out.Summary["previous_deployment"] = previous.DeploymentName
	out.Summary["revision_workload"] = *binding
	// A canonical Deployment can now serve a different release. Draining it
	// would not prove anything about this release's original connections.
	if previous.ID == "" || previous.AppID != app.ID || previous.TenantID != app.TenantID ||
		previous.DeploymentName == "" || previous.DeploymentName == runtime.RuntimeAppResourceName(app) ||
		previous.RuntimeID == "" || previous.ResolvedImageRef == "" || (!aligned && !retirement.AwaitingDrain(previous)) || (aligned && !retirement.HasAlignedRevision(expected)) {
		return out, fmt.Errorf("drain requires an independent release workload identity")
	}
	policy, err := s.Store.GetAppTrafficPolicy(app.TenantID, true, app.ID)
	if err != nil || policy.Mode != model.AppTrafficModeSingle || policy.StableWeight != 100 || policy.CandidateWeight != 0 || policy.CandidateReleaseID != "" || policy.StableReleaseID == "" || (!aligned && policy.StableReleaseID == previous.ID) || (aligned && policy.StableReleaseID != previous.ID) {
		return out, fmt.Errorf("release traffic has not been withdrawn")
	}
	stable, err := s.Store.GetAppRelease(app.TenantID, true, policy.StableReleaseID)
	if err != nil {
		return out, fmt.Errorf("read stable release before drain: %w", err)
	}
	if stable.DeploymentName == previous.DeploymentName || stable.ServiceName == previous.ServiceName {
		return out, fmt.Errorf("stable traffic still uses the previous workload")
	}
	if aligned && !sameReleaseDrainTarget(expected, stable) {
		return out, fmt.Errorf("aligned serving release changed before drain")
	}
	proof, err := s.observeSafeRolloutRetirementTraffic(ctx, app, stable, since)
	if err != nil {
		return out, fmt.Errorf("current stable traffic is not confirmed before drain: %w (waiting=%v)", err, proof.WaitingNodes)
	}
	if !proof.Ready {
		return out, fmt.Errorf("current stable traffic is not confirmed before drain: waiting=%v", proof.WaitingNodes)
	}
	client, err := s.kubeClient()
	if err != nil {
		return out, err
	}
	// Only discovery can reuse this attempt's initial inventory. Every
	// post-observation capture below reads a new complete ownership snapshot.
	initialCtx := releaseinventory.WithInitial(ctx)
	before, err := s.captureReleaseDrainWorkload(initialCtx, client, app, previous)
	if err != nil {
		runningErr := err
		before, err = s.captureReleaseDrainWorkloadMode(initialCtx, client, app, previous, true)
		if err != nil {
			stoppedErr := err
			before, err = s.captureUnstartedReleaseWorkload(initialCtx, client, app, previous)
			if err != nil {
				return out, errors.Join(fmt.Errorf("running workload: %w", runningErr), fmt.Errorf("stopped workload: %w", stoppedErr), fmt.Errorf("unstarted workload: %w", err))
			}
			if !before.Quiesced {
				return out, s.quiesceUnstartedRelease(ctx, client, app, expected, policy, before)
			}
		}
	}
	out.Summary["workload"] = before
	if before.Quiesced {
		out.Source = "kubernetes_zero_replicas"
		out.Summary["source"] = out.Source
	} else if before.RuntimeStopped {
		receipts, err := s.observeStoppedReleaseRuntime(ctx, client, app, previous, before)
		if err != nil {
			return out, err
		}
		out.Source = "verified_cri_runtime"
		out.Summary["source"] = out.Source
		out.Summary["runtime_receipts"] = receipts
		out.FinalCount, out.SampleCount = len(before.Pods), len(receipts)
		out.Summary["runtime_stopped"] = true
	} else {
		// Observation is bounded independently of the agent's configured drain
		// timeout. A busy Pod stays retained and a later reconcile can retry.
		drainCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		quietPeriod := time.Duration(0)
		for _, pod := range before.Pods {
			if period := time.Duration(pod.QuietMS) * time.Millisecond; period > quietPeriod {
				quietPeriod = period
			}
		}
		var idleSince time.Time
		for {
			out.ActiveConnections = 0
			receipts := make([]map[string]any, 0, len(before.Pods))
			for _, pod := range before.Pods {
				started := time.Now().UTC()
				receipt, err := client.observeReleasePodDrain(drainCtx, runtime.NamespaceForTenant(app.TenantID), pod)
				if err != nil {
					out.ObserverErrors++
					return out, fmt.Errorf("observe Pod %s: %w", pod.Name, err)
				}
				out.SampleCount++
				out.ActiveConnections += *receipt.ActiveConnections
				receipts = append(receipts, map[string]any{"pod_uid": pod.UID, "started_at": started, "completed_at": time.Now().UTC(), "receipt": receipt})
			}
			out.Summary["receipts"] = receipts
			out.MaxActiveConnections = max(out.MaxActiveConnections, out.ActiveConnections)
			if out.ActiveConnections == 0 {
				if idleSince.IsZero() {
					idleSince = time.Now()
				}
				if time.Since(idleSince) >= quietPeriod {
					out.FinalCount = len(before.Pods)
					out.Summary["quiet_since"] = idleSince.UTC()
					break
				}
			} else {
				idleSince = time.Time{}
			}
			select {
			case <-drainCtx.Done():
				return out, fmt.Errorf("release did not become idle within observation budget")
			case <-time.After(200 * time.Millisecond):
			}
		}
		if drainCtx.Err() != nil {
			return out, drainCtx.Err()
		}
	}
	after, err := s.recaptureReleaseDrainWorkload(ctx, client, app, previous, before)
	if err != nil {
		return out, fmt.Errorf("recapture release workload after drain: %w", err)
	}
	if !reflect.DeepEqual(before, after) {
		return out, fmt.Errorf("release workload changed during drain observation")
	}
	currentPolicy, err := s.Store.GetAppTrafficPolicy(app.TenantID, true, app.ID)
	if err != nil || !reflect.DeepEqual(policy, currentPolicy) {
		return out, fmt.Errorf("traffic policy changed during drain observation")
	}
	currentRelease, err := s.Store.GetAppRelease(app.TenantID, true, previous.ID)
	if err != nil || !sameReleaseDrainTarget(expected, currentRelease) || ctx.Err() != nil {
		return out, fmt.Errorf("release target changed during drain observation")
	}
	out.Ready = true
	out.Workload = &after
	out.ObservedAt = time.Now().UTC()
	out.Summary["ready"] = true
	out.Summary["active_connections"] = out.ActiveConnections
	out.Summary["observer_errors"] = out.ObserverErrors
	return out, nil
}

func sameReleaseDrainTarget(a, b model.AppRelease) bool {
	return a.ID == b.ID && a.TenantID == b.TenantID && a.AppID == b.AppID && a.RuntimeID == b.RuntimeID && a.ResolvedImageRef == b.ResolvedImageRef &&
		a.DeploymentName == b.DeploymentName && a.ServiceName == b.ServiceName && a.UpstreamURL == b.UpstreamURL && a.Role == b.Role && a.Status == b.Status && a.UpdatedAt.Equal(b.UpdatedAt) && reflect.DeepEqual(a.RevisionWorkload, b.RevisionWorkload)
}

func (s *Service) captureReleaseDrainWorkload(ctx context.Context, client *kubeClient, app model.App, release model.AppRelease) (releaseDrainWorkload, error) {
	return s.captureReleaseDrainWorkloadMode(ctx, client, app, release, false)
}

func (s *Service) captureReleaseDrainWorkloadMode(ctx context.Context, client *kubeClient, app model.App, release model.AppRelease, stopped bool) (releaseDrainWorkload, error) {
	return s.captureDrainWorkload(ctx, client, app, release, stopped, false)
}

// Canonical alignment observes the still-running original Deployment before
// replacing it. This does not grant permission to retire a canonical release.
func (s *Service) captureDrainWorkload(ctx context.Context, client *kubeClient, app model.App, release model.AppRelease, stopped, canonical bool) (releaseDrainWorkload, error) {
	return s.captureDrainWorkloadState(ctx, client, app, release, stopped, canonical, false)
}

func (s *Service) captureDrainWorkloadState(ctx context.Context, client *kubeClient, app model.App, release model.AppRelease, stopped, canonical, unstarted bool) (releaseDrainWorkload, error) {
	releaseRead, err := acquireReleaseRetirementRead(ctx)
	if err != nil {
		return releaseDrainWorkload{}, err
	}
	defer releaseRead()
	if canonical && (stopped || release.ID != "" || release.DeploymentName != runtime.RuntimeAppResourceName(app)) {
		return releaseDrainWorkload{}, fmt.Errorf("invalid canonical drain observation")
	}
	out := releaseDrainWorkload{RuntimeStopped: stopped, Unstarted: unstarted}
	ns := runtime.NamespaceForTenant(app.TenantID)
	deployment, found, err := client.getRawObject(ctx, deploymentAPIPath(ns, release.DeploymentName))
	if err != nil || !found {
		return out, fmt.Errorf("release Deployment is unavailable")
	}
	meta := objectMapField(deployment, "metadata")
	owner := func(metadata map[string]any) bool {
		labels := objectStringMapValue(metadata["labels"])
		return appWorkloadOwnerMatches(metadata, map[string]string{runtime.FugueLabelAppID: app.ID, runtime.FugueLabelTenantID: app.TenantID}) && (canonical || labels[runtime.FugueLabelAppReleaseID] == release.ID)
	}
	if !owner(meta) || objectStringField(meta, "deletionTimestamp") != "" {
		return out, fmt.Errorf("release Deployment ownership or lifecycle differs")
	}
	binding := release.RevisionWorkload
	if binding == nil || binding.DeploymentUID != objectStringField(meta, "uid") || binding.ReleaseKey != objectStringMapValue(nestedObjectValue(deployment, "spec", "template", "metadata", "annotations"))[runtime.FugueAnnotationReleaseKey] {
		return out, fmt.Errorf("drain Deployment differs from immutable binding")
	}
	serviceVersion := ""
	legacyStopped := stopped && binding.BoundAt.IsZero()
	workloadLabelMatches := func(value string) bool { return value == binding.DeploymentName || legacyStopped && value == "" }
	if !canonical {
		service, found, err := client.getRawObject(ctx, "/api/v1/namespaces/"+url.PathEscape(ns)+"/services/"+url.PathEscape(binding.ServiceName))
		if err != nil || !found {
			return out, fmt.Errorf("drain Service unavailable")
		}
		sm := objectMapField(service, "metadata")
		selector := objectStringMapValue(nestedObjectValue(service, "spec", "selector"))
		if objectStringField(sm, "uid") != binding.ServiceUID || objectStringField(sm, "deletionTimestamp") != "" || !owner(sm) || !workloadLabelMatches(selector[runtime.FugueLabelAppWorkload]) || selector[runtime.FugueLabelAppReleaseID] != release.ID {
			return out, fmt.Errorf("drain Service differs from immutable binding")
		}
		serviceVersion = objectStringField(sm, "resourceVersion")
	}
	var dep kubeDeployment
	data, _ := json.Marshal(deployment)
	requireReady := canonical || !retirement.AwaitingDrain(release)
	if err := json.Unmarshal(data, &dep); err != nil || dep.Metadata.UID == "" || dep.Spec.Replicas == nil || *dep.Spec.Replicas < 0 || (!unstarted && *dep.Spec.Replicas == 0) || *dep.Spec.Replicas > 32 || (requireReady && !stopped && !unstarted && !managedDeploymentStatusReady(dep, *dep.Spec.Replicas)) || !s.migrationImageRefsEquivalent(app, deploymentPrimaryContainerImage(dep), release.ResolvedImageRef) {
		return out, fmt.Errorf("release Deployment is not a complete current workload")
	}
	// Promotion readiness is not drain evidence. A withdrawn workload may be
	// unhealthy while its agent can still positively observe every connection.
	// Require a fully observed executable replica set, then validate all Pod and
	// container identities before and after the quiet window instead.
	if !canonical && !stopped && !unstarted && (dep.Status.ObservedGeneration < dep.Metadata.Generation || dep.Status.UpdatedReplicas != *dep.Spec.Replicas || dep.Status.Replicas != *dep.Spec.Replicas) {
		return out, fmt.Errorf("withdrawn Deployment replica identity has not converged")
	}
	if unstarted && *dep.Spec.Replicas == 0 {
		if dep.Status.ObservedGeneration < dep.Metadata.Generation || dep.Status.Replicas != 0 || dep.Status.ReadyReplicas != 0 || dep.Status.AvailableReplicas != 0 || dep.Status.UpdatedReplicas != 0 {
			return out, fmt.Errorf("cancelled release Deployment has not converged to zero")
		}
		out.Quiesced = true
	}
	if unstarted && (dep.Status.ReadyReplicas > 0 || dep.Status.AvailableReplicas > 0) {
		return out, fmt.Errorf("unstarted release still reports serving replicas")
	}
	if dep.Metadata.Generation < binding.DeploymentGeneration {
		return out, fmt.Errorf("drain Deployment generation regressed")
	}
	out.DeploymentUID, out.Generation = dep.Metadata.UID, dep.Metadata.Generation
	out.DeploymentVersion, out.ServiceVersion = objectStringField(meta, "resourceVersion"), serviceVersion
	reader := releaseInventoryReader{client}
	inventory, err := releaseinventory.Read(ctx, reader, ns)
	if err != nil {
		return out, err
	}
	if err := inventory.Err(); err != nil {
		return out, err
	}
	// Follow ownership even when a child's selector labels have changed. A
	// label-only list could hide an old Pod that still owns active connections.
	owned := map[string]string{}
	for _, rs := range inventory.ReplicasForDeployment(out.DeploymentUID) {
		rm := objectMapField(rs, "metadata")
		if appWorkloadControlledBy(rm, "Deployment", release.DeploymentName, out.DeploymentUID) {
			if !owner(rm) || objectStringField(rm, "uid") == "" || objectStringField(rm, "deletionTimestamp") != "" {
				return out, fmt.Errorf("release ReplicaSet ownership or lifecycle differs")
			}
			uid := objectStringField(rm, "uid")
			if unstarted {
				version := objectStringField(rm, "resourceVersion")
				if version == "" {
					return out, fmt.Errorf("unstarted release ReplicaSet has no version")
				}
				out.ReplicaVersions = append(out.ReplicaVersions, uid+":"+version)
				if out.Quiesced {
					rs, found, err := client.getRawObject(ctx, "/apis/apps/v1/namespaces/"+url.PathEscape(ns)+"/replicasets/"+url.PathEscape(objectStringField(rm, "name")))
					if err != nil || !found || !quiescedReleaseReplicaSet(rs, rm) {
						return out, fmt.Errorf("cancelled release ReplicaSet has not converged to zero")
					}
				}
			}
			owned[objectStringField(rm, "name")] = uid
			out.ReplicaSets = append(out.ReplicaSets, uid)
		}
	}
	sort.Strings(out.ReplicaSets)
	sort.Strings(out.ReplicaVersions)
	for _, pod := range inventory.PodsForRelease(release.ID, release.DeploymentName, canonical, owned) {
		pod, err = releaseinventory.HydratePod(ctx, reader, ns, pod)
		if err != nil {
			return out, err
		}
		pm := objectMapField(pod, "metadata")
		belongs := !canonical && objectStringMapValue(pm["labels"])[runtime.FugueLabelAppReleaseID] == release.ID
		if canonical && objectStringMapValue(pm["labels"])[runtime.FugueLabelAppWorkload] == release.DeploymentName {
			belongs = true
		}
		for _, ref := range mapSlice(pm["ownerReferences"]) {
			if uid := owned[objectStringField(ref, "name")]; uid != "" && ref["uid"] == uid {
				belongs = true
			}
		}
		if !belongs {
			continue
		}
		if !owner(pm) || objectStringField(pm, "uid") == "" || objectStringField(pm, "deletionTimestamp") != "" {
			return out, fmt.Errorf("release Pod ownership or lifecycle differs")
		}
		if objectStringMapValue(pm["annotations"])[runtime.FugueAnnotationReleaseKey] != binding.ReleaseKey || !workloadLabelMatches(objectStringMapValue(pm["labels"])[runtime.FugueLabelAppWorkload]) {
			return out, fmt.Errorf("drain Pod belongs to another executable revision")
		}
		p := releaseDrainPod{Name: objectStringField(pm, "name"), UID: objectStringField(pm, "uid"), IP: objectStringField(objectMapField(pod, "status"), "podIP")}
		p.HostNetwork, _ = nestedObjectValue(pod, "spec", "hostNetwork").(bool)
		appContainers := mapSlice(nestedObjectValue(pod, "spec", "containers"))
		if len(appContainers) == 0 || !s.migrationImageRefsEquivalent(app, objectStringField(appContainers[0], "image"), release.ResolvedImageRef) {
			return out, fmt.Errorf("release Pod application image differs")
		}
		for _, port := range mapSlice(appContainers[0]["ports"]) {
			n, ok := port["containerPort"].(float64)
			if !ok || n != float64(int(n)) || n < 1 || n > 65535 || (port["protocol"] != nil && port["protocol"] != "TCP") {
				return out, fmt.Errorf("release application port cannot be observed")
			}
			p.AppPorts = append(p.AppPorts, int(n))
		}
		sort.Ints(p.AppPorts)
		for _, ref := range mapSlice(pm["ownerReferences"]) {
			if rsUID := owned[objectStringField(ref, "name")]; appWorkloadControlledBy(pm, "ReplicaSet", objectStringField(ref, "name"), rsUID) {
				p.ReplicaUID = rsUID
			}
		}
		if p.ReplicaUID == "" {
			return out, fmt.Errorf("release Pod has no verified Deployment owner chain")
		}
		if unstarted {
			if out.Quiesced || !releasePodNeverScheduled(pod) {
				return out, fmt.Errorf("release still has a scheduled or terminating Pod")
			}
			p.Version = objectStringField(pm, "resourceVersion")
			if p.Version == "" {
				return out, fmt.Errorf("unstarted release Pod has no version")
			}
			out.Pods = append(out.Pods, p)
			continue
		}
		if stopped {
			p.Version = objectStringField(pm, "resourceVersion")
			p.Node = objectStringField(objectMapField(pod, "spec"), "nodeName")
			if err := captureStoppedPodIdentity(pod, &p); err != nil {
				return out, err
			}
			if err := captureDrainNodeIdentity(ctx, client, &p); err != nil {
				return out, err
			}
			out.Pods = append(out.Pods, p)
			continue
		}
		for _, field := range []string{"initContainers", "containers"} {
			for _, c := range mapSlice(nestedObjectValue(pod, "spec", field)) {
				if c["name"] != "fugue-drain-agent" {
					continue
				}
				for _, port := range mapSlice(c["ports"]) {
					if port["name"] == "drain-agent" && (port["protocol"] == nil || port["protocol"] == "TCP") {
						n, ok := port["containerPort"].(float64)
						if ok && n == float64(int(n)) {
							p.Port = int(n)
						}
					}
				}
				failClosed := false
				for _, env := range mapSlice(c["env"]) {
					if env["name"] == "FUGUE_DRAIN_FAIL_CLOSED" && env["value"] == "true" {
						failClosed = true
					}
					if env["name"] == "FUGUE_DRAIN_QUIET_PERIOD_SECONDS" {
						seconds, err := strconv.ParseInt(objectStringField(env, "value"), 10, 64)
						if err == nil && seconds > 0 && seconds <= 600 {
							p.QuietMS = seconds * 1000
						}
					}
				}
				if !failClosed {
					return out, fmt.Errorf("drain agent does not require positive observation")
				}
			}
		}
		if len(mapSlice(nestedObjectValue(pod, "spec", "ephemeralContainers"))) > 0 || len(mapSlice(nestedObjectValue(pod, "status", "ephemeralContainerStatuses"))) > 0 {
			return out, fmt.Errorf("release Pod has an unobserved ephemeral runtime")
		}
		if err := captureReleaseApplicationContainers(pod, requireReady, &p); err != nil {
			return out, err
		}
		for _, field := range []string{"initContainerStatuses", "containerStatuses"} {
			for _, c := range mapSlice(nestedObjectValue(pod, "status", field)) {
				if field == "initContainerStatuses" && c["name"] != "fugue-drain-agent" && nestedObjectValue(c, "state", "running") != nil {
					id := objectStringField(c, "containerID")
					if id == "" || canonical && c["ready"] != true {
						return out, fmt.Errorf("release init container has no stable executable identity")
					}
					p.Containers = append(p.Containers, fmt.Sprintf("%s:%s:%v", objectStringField(c, "name"), id, c["restartCount"]))
				}
				if c["name"] == "fugue-drain-agent" && nestedObjectValue(c, "state", "running") != nil {
					id := objectStringField(c, "containerID")
					if id == "" || c["ready"] != true {
						return out, fmt.Errorf("release container is not ready with a stable identity")
					}
					p.Containers = append(p.Containers, fmt.Sprintf("%s:%s:%v", objectStringField(c, "name"), id, c["restartCount"]))
				}
				if c["name"] == "fugue-drain-agent" && c["ready"] == true && nestedObjectValue(c, "state", "running") != nil {
					p.AgentImage = objectStringField(c, "imageID")
					count, _ := c["restartCount"].(float64)
					p.Restarts = int(count)
				}
			}
		}
		if p.Port < 1 || p.Port > 65535 || p.AgentImage == "" || p.QuietMS == 0 || len(p.AppPorts) == 0 || len(p.Containers) < len(appContainers)+1 {
			return out, fmt.Errorf("release Pod has no ready drain agent identity")
		}
		sort.Strings(p.Containers)
		out.Pods = append(out.Pods, p)
	}
	if !unstarted && len(out.Pods) != *dep.Spec.Replicas {
		return out, fmt.Errorf("release Pod set does not match complete Deployment")
	}
	sort.Slice(out.Pods, func(i, j int) bool { return out.Pods[i].UID < out.Pods[j].UID })
	return out, nil
}

func (c *kubeClient) observeReleasePodDrain(ctx context.Context, namespace string, pod releaseDrainPod) (drainprotocol.Snapshot, error) {
	port := strconv.Itoa(pod.Port)
	path := "/api/v1/namespaces/" + url.PathEscape(namespace) + "/pods/" + url.PathEscape(pod.Name+":"+port) + "/proxy/drain/observe"
	proxy := *c.client
	proxy.CheckRedirect = refuseDrainRedirect
	result, err := requestReleasePodDrain(ctx, &proxy, c.baseURL+path, c.bearerToken, "kubernetes_pod_proxy", namespace, pod)

	var failure *podDrainProxyError
	if c.drainDirectClient == nil || ctx.Err() != nil || !errors.As(err, &failure) ||
		failure.observation.Cause != "kubernetes_pod_proxy_unavailable" {
		return result, err
	}

	// The Kubernetes host-side proxy can fail while controller-to-Pod traffic
	// works. Only dial the private address captured from the verified Pod, and
	// keep namespace, Pod, nonce and port validation identical on both paths.
	ip, ipErr := netip.ParseAddr(pod.IP)
	if ipErr != nil || !ip.IsPrivate() || ip.Zone() != "" || pod.HostNetwork || pod.UID == "" {
		return result, err
	}
	endpoint := "http://" + net.JoinHostPort(ip.String(), port) + "/drain/observe"
	result, directErr := requestReleasePodDrain(ctx, c.drainDirectClient, endpoint, "", "direct_pod_ip", namespace, pod)
	if directErr != nil {
		return result, errors.Join(err, directErr)
	}
	return result, nil
}

func requestReleasePodDrain(ctx context.Context, client *http.Client, endpoint, bearerToken, transport, namespace string, pod releaseDrainPod) (result drainprotocol.Snapshot, resultErr error) {
	observation := newPodDrainObservation(ctx, namespace, pod)
	observation.Transport = transport
	fail := func(stage, cause string, err error) error {
		observation.Stage, observation.Cause = stage, cause
		return &podDrainProxyError{observation: observation.finish(ctx), err: err}
	}
	defer func() {
		if resultErr == nil {
			observation.Stage = "complete"
			observation.ActiveConnections = *result.ActiveConnections
		}
		recordPodDrainObservation(observation.finish(ctx))
	}()
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return result, fail("nonce", "random_unavailable", err)
	}
	nonce := hex.EncodeToString(random[:])
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"?nonce="+nonce, nil)
	if err != nil {
		return result, fail("request", "invalid_request", err)
	}
	if bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+bearerToken)
	}
	response, err := client.Do(req)
	if err != nil {
		return result, fail("request", podDrainFailureCause(err), err)
	}
	defer response.Body.Close()
	observation.StatusCode = response.StatusCode
	if response.StatusCode != http.StatusOK {
		if transport == "kubernetes_pod_proxy" && response.StatusCode == http.StatusServiceUnavailable {
			var status metav1.Status
			var extra any
			decoder := json.NewDecoder(io.LimitReader(response.Body, 4096))
			if err := decoder.Decode(&status); err == nil && decoder.Decode(&extra) == io.EOF &&
				status.Kind == "Status" && status.APIVersion == "v1" && status.Status == metav1.StatusFailure &&
				status.Code == http.StatusServiceUnavailable && status.Reason == metav1.StatusReasonServiceUnavailable &&
				strings.HasPrefix(status.Message, "error trying to reach service: ") {
				return result, fail("status", "kubernetes_pod_proxy_unavailable", nil)
			}
		}
		return result, fail("status", "http_status", nil)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, 4097))
	if err != nil {
		return result, fail("body", podDrainFailureCause(err), err)
	}
	if len(body) > 4096 {
		return result, fail("body", "response_too_large", nil)
	}
	decoder := json.NewDecoder(strings.NewReader(string(body)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&result); err != nil {
		return result, fail("receipt", "invalid_json", err)
	}
	var extra any
	if decoder.Decode(&extra) != io.EOF || result.APIVersion != drainprotocol.Version || result.Nonce != nonce || result.Pod != pod.Name || result.Namespace != namespace ||
		result.ActiveConnections == nil || *result.ActiveConnections < 0 || !reflect.DeepEqual(result.AppPorts, pod.AppPorts) {
		return result, fail("receipt", "incomplete_receipt", nil)
	}
	return result, nil
}
