package api

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"fugue/internal/api/internal/nodediagnosis"
	"fugue/internal/httpx"
	"fugue/internal/model"

	corev1 "k8s.io/api/core/v1"
)

const (
	clusterNodeJanitorSelector     = "app.kubernetes.io/component=node-janitor"
	clusterNodeJanitorContainer    = "node-janitor"
	clusterNodeDiagnosisEventLimit = 20
)

type clusterNodeMetricsDiagnosis struct {
	Status   string   `json:"status"`
	Summary  string   `json:"summary"`
	Evidence []string `json:"evidence"`
	Warnings []string `json:"warnings"`
}

type clusterNodeDiagnosis struct {
	Node                 *model.ClusterNode                  `json:"node,omitempty"`
	Summary              string                              `json:"summary"`
	JanitorNamespace     string                              `json:"janitor_namespace,omitempty"`
	JanitorPod           string                              `json:"janitor_pod,omitempty"`
	Filesystems          []nodediagnosis.FilesystemUsage     `json:"filesystems"`
	HotPaths             []nodediagnosis.PathUsage           `json:"hot_paths"`
	Journal              []nodediagnosis.JournalEntry        `json:"journal"`
	Events               []model.ClusterEvent                `json:"events"`
	Metrics              *clusterNodeMetricsDiagnosis        `json:"metrics,omitempty"`
	ControlPlaneIncident *nodediagnosis.ControlPlaneIncident `json:"control_plane_incident,omitempty"`
	Warnings             []string                            `json:"warnings"`
}

func (s *Server) handleGetClusterNodeDiagnosis(w http.ResponseWriter, r *http.Request) {
	principal, ok := requirePlatformAdmin(w, r)
	if !ok {
		return
	}

	nodeName := strings.TrimSpace(r.PathValue("name"))
	if nodeName == "" {
		httpx.WriteError(w, http.StatusBadRequest, "node name is required")
		return
	}
	scope := nodediagnosis.ScopeAll
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "invalid diagnosis query parameters")
		return
	}
	if values, present := query["scope"]; present {
		if len(values) != 1 {
			httpx.WriteError(w, http.StatusBadRequest, "exactly one diagnosis scope is allowed")
			return
		}
		scope = nodediagnosis.Scope(values[0])
		switch scope {
		case nodediagnosis.ScopeAll, nodediagnosis.ScopeDisk, nodediagnosis.ScopeJournal, nodediagnosis.ScopeMetrics:
		default:
			httpx.WriteError(w, http.StatusBadRequest, "diagnosis scope must be all, disk, journal, or metrics")
			return
		}
	}

	client, err := s.requireClusterNodeClient()
	if err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	defer client.closeIdleConnections()

	snapshots, err := s.loadClusterNodeInventory(r.Context())
	if err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, err.Error())
		return
	}

	snapshot, found := findClusterNodeSnapshotByName(snapshots, nodeName)
	if !found {
		httpx.WriteError(w, http.StatusNotFound, "cluster node not found")
		return
	}

	diagnosis, err := s.diagnoseClusterNode(r.Context(), client, snapshot, scope)
	if err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, err.Error())
		return
	}

	s.appendAudit(principal, "cluster.node.diagnosis.read", "node", nodeName, principal.TenantID, map[string]string{
		"node": nodeName, "scope": string(scope),
	})
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"diagnosis": diagnosis})
}

func findClusterNodeSnapshotByName(snapshots []clusterNodeSnapshot, nodeName string) (clusterNodeSnapshot, bool) {
	nodeName = strings.TrimSpace(nodeName)
	for _, snapshot := range snapshots {
		if strings.EqualFold(strings.TrimSpace(snapshot.node.Name), nodeName) {
			return snapshot, true
		}
	}
	return clusterNodeSnapshot{}, false
}

func (s *Server) diagnoseClusterNode(ctx context.Context, client *clusterNodeClient, snapshot clusterNodeSnapshot, scope nodediagnosis.Scope) (clusterNodeDiagnosis, error) {
	diagnosis := clusterNodeDiagnosis{
		Node:        cloneClusterNodeForDiagnosis(snapshot.node),
		Filesystems: []nodediagnosis.FilesystemUsage{},
		HotPaths:    []nodediagnosis.PathUsage{},
		Journal:     []nodediagnosis.JournalEntry{},
		Events:      []model.ClusterEvent{},
		Warnings:    []string{},
	}

	events, err := client.listClusterEvents(ctx, "")
	if err != nil {
		diagnosis.Warnings = append(diagnosis.Warnings, fmt.Sprintf("cluster events unavailable: %v", err))
	} else {
		diagnosis.Events = filterClusterNodeDiagnosisEvents(events, snapshot)
	}

	freshSummary, summaryErr := client.getNodeSummary(ctx, snapshot.node.Name)
	diagnosis.Metrics = buildClusterNodeMetricsDiagnosis(snapshot.node, freshSummary, summaryErr)
	if summaryErr != nil {
		diagnosis.Warnings = append(diagnosis.Warnings, fmt.Sprintf("fresh node summary unavailable: %v", summaryErr))
	}

	janitorNamespace, janitorPod, err := s.findNodeJanitorPod(ctx, client, snapshot.node.Name)
	if err != nil {
		diagnosis.Summary = buildClusterNodeDiagnosisSummary(snapshot.node, scope)
		diagnosis.Warnings = append(diagnosis.Warnings, err.Error())
		return diagnosis, nil
	}
	diagnosis.JanitorNamespace = janitorNamespace
	diagnosis.JanitorPod = janitorPod

	host := nodediagnosis.Capture(ctx, scope, func(ctx context.Context, script string) ([]byte, error) {
		return s.runNodeJanitorCommand(ctx, janitorNamespace, janitorPod, script)
	})
	diagnosis.Filesystems = host.Filesystems
	diagnosis.HotPaths = host.HotPaths
	diagnosis.Journal = host.Journal
	diagnosis.ControlPlaneIncident = host.ControlPlaneIncident
	diagnosis.Warnings = append(diagnosis.Warnings, host.Warnings...)
	if diagnosis.Metrics != nil {
		diagnosis.Metrics.Evidence = append(diagnosis.Metrics.Evidence, nodediagnosis.MetricsEvidence(host.Journal)...)
	}

	diagnosis.Summary = buildClusterNodeDiagnosisSummary(snapshot.node, scope)
	return diagnosis, nil
}

func cloneClusterNodeForDiagnosis(node model.ClusterNode) *model.ClusterNode {
	cloned := node
	if len(node.Roles) > 0 {
		cloned.Roles = append([]string(nil), node.Roles...)
	}
	if len(node.Workloads) > 0 {
		workloads := make([]model.ClusterNodeWorkload, len(node.Workloads))
		copy(workloads, node.Workloads)
		cloned.Workloads = workloads
	}
	if len(node.Conditions) > 0 {
		conditions := make(map[string]model.ClusterNodeCondition, len(node.Conditions))
		for key, value := range node.Conditions {
			conditions[key] = value
		}
		cloned.Conditions = conditions
	}
	return &cloned
}

func buildClusterNodeMetricsDiagnosis(node model.ClusterNode, summary *kubeNodeSummary, summaryErr error) *clusterNodeMetricsDiagnosis {
	evidence := []string{}
	warnings := []string{}
	if clusterNodeConditionIsTrue(node, clusterNodeConditionDisk) {
		evidence = append(evidence, "node condition DiskPressure=True")
	}
	if clusterNodeConditionIsTrue(node, clusterNodeConditionMemory) {
		evidence = append(evidence, "node condition MemoryPressure=True")
	}
	if summaryErr != nil {
		warnings = append(warnings, summaryErr.Error())
	}
	if summary != nil {
		evidence = append(evidence, "kubelet stats/summary responded successfully")
		return &clusterNodeMetricsDiagnosis{
			Status:   "available",
			Summary:  fmt.Sprintf("kubelet stats/summary is available for node %s", strings.TrimSpace(node.Name)),
			Evidence: evidence,
			Warnings: warnings,
		}
	}
	if node.CPU == nil && node.Memory == nil && node.EphemeralStorage == nil {
		evidence = append(evidence, "cluster inventory currently shows '-' for node metrics")
	}
	summaryText := fmt.Sprintf("kubelet stats/summary is unavailable for node %s", strings.TrimSpace(node.Name))
	if summaryErr != nil {
		summaryText = fmt.Sprintf("%s: %v", summaryText, summaryErr)
	}
	return &clusterNodeMetricsDiagnosis{
		Status:   "missing",
		Summary:  summaryText,
		Evidence: evidence,
		Warnings: warnings,
	}
}

func buildClusterNodeDiagnosisSummary(node model.ClusterNode, scope nodediagnosis.Scope) string {
	name := strings.TrimSpace(node.Name)
	if clusterNodeConditionIsTrue(node, clusterNodeConditionDisk) {
		return fmt.Sprintf("node %s is reporting DiskPressure (diagnosis scope: %s)", name, scope)
	}
	return fmt.Sprintf("node %s diagnosis (scope: %s)", name, scope)
}

func clusterNodeConditionIsTrue(node model.ClusterNode, conditionType string) bool {
	if len(node.Conditions) == 0 {
		return false
	}
	condition, ok := node.Conditions[strings.TrimSpace(conditionType)]
	return ok && strings.EqualFold(strings.TrimSpace(condition.Status), "True")
}

func (s *Server) findNodeJanitorPod(ctx context.Context, client *clusterNodeClient, nodeName string) (string, string, error) {
	namespaces := []string{}
	if namespace := strings.TrimSpace(s.controlPlaneNamespace); namespace != "" {
		namespaces = append(namespaces, namespace)
	}
	namespaces = append(namespaces, "")

	seen := map[string]struct{}{}
	var lastErr error
	for _, namespace := range namespaces {
		if _, ok := seen[namespace]; ok {
			continue
		}
		seen[namespace] = struct{}{}
		pods, err := client.listCorePods(ctx, namespace, clusterNodeJanitorSelector)
		if err != nil {
			lastErr = err
			continue
		}
		var notReadyPod string
		for _, pod := range pods {
			if !strings.EqualFold(strings.TrimSpace(pod.Spec.NodeName), strings.TrimSpace(nodeName)) {
				continue
			}
			if nodeJanitorPodCanExec(pod) {
				return strings.TrimSpace(pod.Namespace), strings.TrimSpace(pod.Name), nil
			}
			if notReadyPod == "" {
				notReadyPod = describeNodeJanitorPodReadiness(pod)
			}
		}
		if notReadyPod != "" {
			return "", "", fmt.Errorf("node-janitor pod for node %s is not ready (%s)", strings.TrimSpace(nodeName), notReadyPod)
		}
	}
	if lastErr != nil {
		return "", "", fmt.Errorf("node-janitor pod lookup failed: %v", lastErr)
	}
	return "", "", fmt.Errorf("node-janitor pod for node %s was not found", strings.TrimSpace(nodeName))
}

func nodeJanitorPodCanExec(pod corev1.Pod) bool {
	if !strings.EqualFold(strings.TrimSpace(string(pod.Status.Phase)), string(corev1.PodRunning)) {
		return false
	}
	for _, status := range pod.Status.ContainerStatuses {
		if strings.TrimSpace(status.Name) == clusterNodeJanitorContainer && status.State.Running != nil {
			return true
		}
	}
	return false
}

func describeNodeJanitorPodReadiness(pod corev1.Pod) string {
	parts := []string{}
	if name := strings.TrimSpace(pod.Name); name != "" {
		parts = append(parts, "pod="+name)
	}
	if namespace := strings.TrimSpace(pod.Namespace); namespace != "" {
		parts = append(parts, "namespace="+namespace)
	}
	if phase := strings.TrimSpace(string(pod.Status.Phase)); phase != "" {
		parts = append(parts, "phase="+phase)
	}
	if reason := strings.TrimSpace(pod.Status.Reason); reason != "" {
		parts = append(parts, "reason="+reason)
	}
	for _, status := range pod.Status.ContainerStatuses {
		if strings.TrimSpace(status.Name) != clusterNodeJanitorContainer {
			continue
		}
		switch {
		case status.State.Waiting != nil && strings.TrimSpace(status.State.Waiting.Reason) != "":
			parts = append(parts, "container_reason="+strings.TrimSpace(status.State.Waiting.Reason))
		case status.State.Terminated != nil && strings.TrimSpace(status.State.Terminated.Reason) != "":
			parts = append(parts, "container_reason="+strings.TrimSpace(status.State.Terminated.Reason))
		case status.State.Running == nil:
			parts = append(parts, "container_reason=NotRunning")
		}
		break
	}
	if len(parts) == 0 {
		return "pod status unavailable"
	}
	return strings.Join(parts, " ")
}

func (s *Server) runNodeJanitorCommand(ctx context.Context, namespace, podName, script string) ([]byte, error) {
	runner := s.filesystemExecRunner
	if runner == nil {
		runner = kubeFilesystemExecRunner{}
	}
	output, _, err := runClusterExecWithRetries(
		ctx,
		runner,
		namespace,
		podName,
		clusterNodeJanitorContainer,
		[]string{"/bin/bash", "-lc", script},
		2,
		250*time.Millisecond,
		0, // Capture sets a separate, encompassing deadline for each collector.
	)
	if err != nil {
		return nil, err
	}
	return output, nil
}

func filterClusterNodeDiagnosisEvents(events []corev1.Event, snapshot clusterNodeSnapshot) []model.ClusterEvent {
	podNames := map[string]struct{}{}
	for _, pod := range snapshot.pods {
		if name := strings.TrimSpace(pod.Metadata.Name); name != "" {
			podNames[name] = struct{}{}
		}
	}

	out := make([]model.ClusterEvent, 0, len(events))
	for _, event := range events {
		if eventRelevantToClusterNodeDiagnosis(event, snapshot.node.Name, podNames) {
			out = append(out, clusterEventFromCore(event))
		}
	}
	sort.Slice(out, func(i, j int) bool {
		left := clusterEventSortTime(out[i])
		right := clusterEventSortTime(out[j])
		if !left.Equal(right) {
			return left.After(right)
		}
		return out[i].Name < out[j].Name
	})
	if len(out) > clusterNodeDiagnosisEventLimit {
		out = out[:clusterNodeDiagnosisEventLimit]
	}
	return out
}

func eventRelevantToClusterNodeDiagnosis(event corev1.Event, nodeName string, podNames map[string]struct{}) bool {
	switch strings.TrimSpace(event.InvolvedObject.Kind) {
	case "Node":
		return strings.EqualFold(strings.TrimSpace(event.InvolvedObject.Name), strings.TrimSpace(nodeName))
	case "Pod":
		_, ok := podNames[strings.TrimSpace(event.InvolvedObject.Name)]
		return ok
	default:
		return false
	}
}
