package api

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"fugue/internal/api/internal/queryrow"
	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/runtime"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

const appRolloutTimelineDefaultWindow = 10 * time.Minute

type deploymentTimelineClient interface {
	getDeployment(ctx context.Context, namespace, name string) (appsv1.Deployment, bool, error)
}

type podPresenceTimelineClient interface {
	podExists(ctx context.Context, namespace, name string) (bool, error)
}

type endpointSliceTimelineClient interface {
	listEndpointSlicesForService(ctx context.Context, namespace, serviceName string) ([]discoveryv1.EndpointSlice, error)
}

type endpointTimelineClient interface {
	getEndpointsForService(ctx context.Context, namespace, serviceName string) (corev1.Endpoints, bool, error)
}

type eventTimelineClient interface {
	listEventsByInvolvedObjectName(ctx context.Context, namespace, name string) ([]corev1.Event, error)
}

type namespaceEventTimelineClient interface {
	listEvents(ctx context.Context, namespace string) ([]corev1.Event, error)
}

func (s *Server) handleGetAppRolloutTimeline(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principalCanReadAppObservability(principal) {
		httpx.WriteError(w, http.StatusForbidden, "missing app.observability.read scope")
		return
	}
	app, allowed := s.loadAuthorizedAppMetadata(w, r, principal)
	if !allowed {
		return
	}
	aroundRaw := strings.TrimSpace(r.URL.Query().Get("around"))
	if aroundRaw == "" {
		httpx.WriteError(w, http.StatusBadRequest, "around is required")
		return
	}
	windowSize, err := parseRolloutTimelineWindow(r.URL.Query().Get("window"))
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	source := s.appObservabilitySourceStatus(app.ID, "analytics", "rollout timeline query backend is not wired yet")
	around, aroundKind, observedRequest, err := s.resolveRolloutTimelineAround(r.Context(), app, aroundRaw, source)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	window := appObservabilityWindow{
		Since: around.Add(-windowSize).UTC().Format(time.RFC3339Nano),
		Until: around.Add(windowSize).UTC().Format(time.RFC3339Nano),
	}

	timeline := map[string]any{
		"source": source,
		"app": map[string]any{
			"id":         app.ID,
			"name":       app.Name,
			"tenant_id":  app.TenantID,
			"project_id": app.ProjectID,
			"runtime_id": app.Spec.RuntimeID,
		},
		"around": map[string]any{
			"value": aroundRaw,
			"kind":  aroundKind,
			"time":  around.UTC().Format(time.RFC3339Nano),
		},
		"window":     window,
		"operations": s.rolloutTimelineOperations(app, window),
	}
	if observedRequest != nil {
		timeline["observed_request_release"] = observedRequest
	}

	clickHouseWarnings := []string{}
	drainLogs := []map[string]any{}
	if source.Status != "disabled" && observabilityExporterActive(source.ActiveExporters, "analytics") {
		source.Status = "available"
		source.Available = true
		source.Reason = "rollout timeline query backend returned data"
		events, err := s.queryRolloutTimelineAppEvents(r.Context(), app.ID, window)
		if err != nil {
			source.Status = "degraded"
			source.Available = false
			source.Reason = err.Error()
			clickHouseWarnings = append(clickHouseWarnings, "app_events: "+err.Error())
		}
		requests, err := s.queryRolloutTimeline5xx(r.Context(), app.ID, window)
		if err != nil {
			source.Status = "degraded"
			source.Available = false
			source.Reason = err.Error()
			clickHouseWarnings = append(clickHouseWarnings, "request_facts: "+err.Error())
		}
		timeline["events"] = events
		timeline["requests_5xx"] = requests
	} else {
		timeline["events"] = []map[string]any{}
		timeline["requests_5xx"] = []map[string]any{}
	}
	if source.Status != "disabled" && observabilityExporterActive(source.ActiveExporters, "logs") {
		logs, err := s.queryRolloutTimelineDrainLogs(r.Context(), app.ID, window)
		if err != nil {
			clickHouseWarnings = append(clickHouseWarnings, "logs: "+err.Error())
		} else {
			drainLogs = logs
		}
	}

	kubernetes, kubeWarnings := s.rolloutTimelineKubernetes(r.Context(), app, drainLogs)
	timeline["kubernetes"] = kubernetes
	warnings := append(clickHouseWarnings, kubeWarnings...)
	if len(warnings) > 0 {
		timeline["warnings"] = warnings
	}
	timeline["source"] = source
	s.appendAudit(principal, "app.rollout.timeline.read", "app", app.ID, app.TenantID, map[string]string{
		"around_kind": aroundKind,
		"window":      windowSize.String(),
	})
	httpx.WriteJSON(w, http.StatusOK, timeline)
}

func parseRolloutTimelineWindow(raw string) (time.Duration, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return appRolloutTimelineDefaultWindow, nil
	}
	duration, err := time.ParseDuration(raw)
	if err != nil || duration <= 0 {
		return 0, fmt.Errorf("window must be a positive duration such as 10m")
	}
	if duration > appObservabilityMaxWindow/2 {
		return 0, fmt.Errorf("window cannot exceed %s", (appObservabilityMaxWindow / 2).String())
	}
	return duration, nil
}

type rolloutTimelineRequestRelease struct {
	ReleaseID     string    `json:"release_id"`
	RequestID     string    `json:"request_id"`
	ObservedAt    time.Time `json:"observed_at"`
	BundleVersion string    `json:"bundle_version,omitempty"`
}

func (s *Server) resolveRolloutTimelineAround(ctx context.Context, app model.App, raw string, source appObservabilitySourceStatus) (time.Time, string, *rolloutTimelineRequestRelease, error) {
	if parsed, err := parseAppObservabilityTimestamp(raw); err == nil {
		return parsed.UTC(), "time", nil, nil
	}
	if source.Status == "disabled" || !observabilityExporterActive(source.ActiveExporters, "analytics") {
		return time.Time{}, "", nil, fmt.Errorf("around must be RFC3339 when request analytics is unavailable")
	}
	owned := "app_id = " + quoteClickHouseString(app.ID) + " AND tenant_id = " + quoteClickHouseString(app.TenantID)
	correlation := quoteClickHouseString(raw)
	query := "SELECT ts, app_id, tenant_id, request_id, bundle_version, " +
		"if(origin_connected AND error_type = '' AND JSONHas(summary_json, 'origin_ttfb_ms'), JSONExtractString(summary_json, 'release_id'), '') AS observed_release_id " +
		"FROM request_facts WHERE ((" + owned + ") OR app_id = '')" +
		" AND (request_id = " + correlation + " OR trace_id = " + correlation +
		" OR ((" + owned + ") AND JSONExtractString(summary_json, 'edge_request_id') = " + correlation + "))" +
		" ORDER BY if(app_id = " + quoteClickHouseString(app.ID) + ", 0, 1), ts DESC LIMIT 1 FORMAT JSONEachRow"
	rows, err := s.queryAppObservabilityClickHouse(ctx, query)
	if err != nil {
		return time.Time{}, "", nil, err
	}
	if len(rows) == 0 {
		return time.Time{}, "", nil, fmt.Errorf("request id or trace id %q was not found in request_facts", raw)
	}
	parsed, err := parseAppObservabilityTimestamp(queryrow.String(rows[0], "ts"))
	if err != nil {
		return time.Time{}, "", nil, fmt.Errorf("request id %q resolved to an invalid timestamp", raw)
	}
	return parsed.UTC(), "request_id", observedRolloutRequestRelease(app, parsed.UTC(), rows[0]), nil
}

func observedRolloutRequestRelease(app model.App, at time.Time, row map[string]any) *rolloutTimelineRequestRelease {
	release, request := queryrow.String(row, "observed_release_id"), queryrow.String(row, "request_id")
	if release == "" || request == "" || queryrow.String(row, "app_id") != app.ID || queryrow.String(row, "tenant_id") != app.TenantID {
		return nil
	}
	return &rolloutTimelineRequestRelease{ReleaseID: release, RequestID: request, ObservedAt: at, BundleVersion: queryrow.String(row, "bundle_version")}
}

func (s *Server) rolloutTimelineOperations(app model.App, window appObservabilityWindow) []map[string]any {
	ops, err := s.store.ListOperationsByApp(app.TenantID, true, app.ID)
	if err != nil {
		return []map[string]any{{"warning": err.Error()}}
	}
	since, until, err := parseAppObservabilityWindowTimes(window)
	if err != nil {
		return nil
	}
	out := []map[string]any{}
	for _, op := range ops {
		if !operationOverlapsWindow(op, since, until) {
			continue
		}
		item := map[string]any{
			"id":                  op.ID,
			"type":                op.Type,
			"status":              op.Status,
			"execution_mode":      op.ExecutionMode,
			"requested_by_type":   op.RequestedByType,
			"target_runtime_id":   op.TargetRuntimeID,
			"assigned_runtime_id": op.AssignedRuntimeID,
			"created_at":          op.CreatedAt.UTC().Format(time.RFC3339Nano),
			"updated_at":          op.UpdatedAt.UTC().Format(time.RFC3339Nano),
			"result_message":      op.ResultMessage,
			"error_message":       op.ErrorMessage,
		}
		if op.StartedAt != nil {
			item["started_at"] = op.StartedAt.UTC().Format(time.RFC3339Nano)
		}
		if op.CompletedAt != nil {
			item["completed_at"] = op.CompletedAt.UTC().Format(time.RFC3339Nano)
		}
		out = append(out, item)
	}
	sort.Slice(out, func(i, j int) bool {
		return strings.TrimSpace(fmt.Sprint(out[i]["created_at"])) < strings.TrimSpace(fmt.Sprint(out[j]["created_at"]))
	})
	return out
}

func operationOverlapsWindow(op model.Operation, since, until time.Time) bool {
	for _, ts := range []time.Time{op.CreatedAt, op.UpdatedAt} {
		if !ts.IsZero() && !ts.Before(since) && !ts.After(until) {
			return true
		}
	}
	for _, ts := range []*time.Time{op.StartedAt, op.CompletedAt} {
		if ts != nil && !ts.IsZero() && !ts.Before(since) && !ts.After(until) {
			return true
		}
	}
	return false
}

func (s *Server) queryRolloutTimelineAppEvents(ctx context.Context, appID string, window appObservabilityWindow) ([]map[string]any, error) {
	since, until, err := parseAppObservabilityWindowTimes(window)
	if err != nil {
		return nil, err
	}
	query := "SELECT ts, event_type, severity, operation_id, deployment_id, runtime_id, pod, message, attributes_json " +
		"FROM app_events WHERE app_id = " + quoteClickHouseString(appID) +
		" AND ts >= " + clickHouseDateTime64Literal(since) +
		" AND ts <= " + clickHouseDateTime64Literal(until) +
		" ORDER BY ts ASC LIMIT 500 FORMAT JSONEachRow"
	rows, err := s.queryAppObservabilityClickHouse(ctx, query)
	if err != nil {
		return nil, err
	}
	out := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		out = append(out, map[string]any{
			"timestamp":     queryrow.String(row, "ts"),
			"event_type":    queryrow.String(row, "event_type"),
			"severity":      queryrow.String(row, "severity"),
			"operation_id":  queryrow.String(row, "operation_id"),
			"deployment_id": queryrow.String(row, "deployment_id"),
			"runtime_id":    queryrow.String(row, "runtime_id"),
			"pod":           queryrow.String(row, "pod"),
			"message":       queryrow.String(row, "message"),
			"attributes":    parseJSONMapField(row["attributes_json"]),
		})
	}
	return out, nil
}

func (s *Server) queryRolloutTimeline5xx(ctx context.Context, appID string, window appObservabilityWindow) ([]map[string]any, error) {
	since, until, err := parseAppObservabilityWindowTimes(window)
	if err != nil {
		return nil, err
	}
	query := "SELECT ts, trace_id, request_id, hostname, path_template, method, status_code, status_class, duration_ms, ttfb_ms, upstream_ms, error_type, edge_id, pod " +
		"FROM request_facts WHERE app_id = " + quoteClickHouseString(appID) +
		" AND ts >= " + clickHouseDateTime64Literal(since) +
		" AND ts <= " + clickHouseDateTime64Literal(until) +
		" AND status_code >= 500 ORDER BY ts ASC LIMIT 200 FORMAT JSONEachRow"
	rows, err := s.queryAppObservabilityClickHouse(ctx, query)
	if err != nil {
		return nil, err
	}
	out := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		out = append(out, map[string]any{
			"timestamp":    queryrow.String(row, "ts"),
			"trace_id":     queryrow.String(row, "trace_id"),
			"request_id":   queryrow.String(row, "request_id"),
			"hostname":     queryrow.String(row, "hostname"),
			"path":         queryrow.String(row, "path_template"),
			"method":       queryrow.String(row, "method"),
			"status_code":  row["status_code"],
			"status_class": queryrow.String(row, "status_class"),
			"duration_ms":  row["duration_ms"],
			"ttfb_ms":      row["ttfb_ms"],
			"upstream_ms":  row["upstream_ms"],
			"error_type":   queryrow.String(row, "error_type"),
			"edge_id":      queryrow.String(row, "edge_id"),
			"pod":          queryrow.String(row, "pod"),
		})
	}
	return out, nil
}

func (s *Server) queryRolloutTimelineDrainLogs(ctx context.Context, appID string, window appObservabilityWindow) ([]map[string]any, error) {
	query := url.Values{}
	query.Set("grep", "fugue_drain_")
	query.Set("limit", "1000")
	logs, err := s.queryAppObservabilityLogs(ctx, appID, window, query)
	if err != nil {
		return nil, err
	}
	filtered := make([]map[string]any, 0, len(logs))
	for _, entry := range logs {
		message := strings.TrimSpace(fmt.Sprint(entry["message"]))
		if !strings.Contains(message, "fugue_drain_") {
			continue
		}
		filtered = append(filtered, entry)
	}
	sort.SliceStable(filtered, func(i, j int) bool {
		return strings.TrimSpace(fmt.Sprint(filtered[i]["timestamp"])) < strings.TrimSpace(fmt.Sprint(filtered[j]["timestamp"]))
	})
	return filtered, nil
}

func (s *Server) rolloutTimelineKubernetes(ctx context.Context, app model.App, drainLogs []map[string]any) (map[string]any, []string) {
	namespace := runtime.NamespaceForTenant(app.TenantID)
	selector, _, err := runtimeLogTarget(app, "app")
	if err != nil {
		return map[string]any{}, []string{err.Error()}
	}
	client, err := s.newLogsClient(namespace)
	if err != nil {
		return map[string]any{}, []string{err.Error()}
	}
	warnings := []string{}
	result := map[string]any{
		"namespace": namespace,
		"selector":  selector,
	}
	pods, err := client.listPodsBySelector(ctx, namespace, selector)
	if err != nil {
		warnings = append(warnings, "pods: "+err.Error())
	} else {
		result["pods"] = rolloutTimelinePods(pods)
	}
	if rsClient, ok := any(client).(replicaSetInventoryClient); ok {
		replicaSets, err := rsClient.listReplicaSetsBySelector(ctx, namespace, selector)
		if err != nil {
			warnings = append(warnings, "replica_sets: "+err.Error())
		} else {
			result["replica_sets"] = rolloutTimelineReplicaSets(replicaSets)
		}
	}
	deploymentName := runtime.RuntimeAppResourceName(app)
	if deploymentClient, ok := any(client).(deploymentTimelineClient); ok {
		deployment, found, err := deploymentClient.getDeployment(ctx, namespace, deploymentName)
		if err != nil {
			warnings = append(warnings, "deployment: "+err.Error())
		} else if found {
			result["deployment"] = rolloutTimelineDeployment(deployment)
		}
	}
	serviceName := runtime.RuntimeAppServiceName(app)
	if endpointClient, ok := any(client).(endpointSliceTimelineClient); ok {
		slices, err := endpointClient.listEndpointSlicesForService(ctx, namespace, serviceName)
		if err != nil {
			warnings = append(warnings, "endpoints: "+err.Error())
		} else {
			result["endpoints"] = rolloutTimelineEndpointSliceSummary(serviceName, slices)
			if len(slices) == 0 {
				if legacyClient, ok := any(client).(endpointTimelineClient); ok {
					endpoints, found, err := legacyClient.getEndpointsForService(ctx, namespace, serviceName)
					if err != nil {
						warnings = append(warnings, "endpoints: "+err.Error())
					} else if found {
						result["endpoints"] = rolloutTimelineLegacyEndpointSummary(serviceName, endpoints)
					}
				}
			}
		}
	} else if legacyClient, ok := any(client).(endpointTimelineClient); ok {
		endpoints, found, err := legacyClient.getEndpointsForService(ctx, namespace, serviceName)
		if err != nil {
			warnings = append(warnings, "endpoints: "+err.Error())
		} else if found {
			result["endpoints"] = rolloutTimelineLegacyEndpointSummary(serviceName, endpoints)
		}
	}
	if eventClient, ok := any(client).(eventTimelineClient); ok {
		names := rolloutTimelineEventObjectNames(deploymentName, result)
		events := []map[string]any{}
		if namespaceEventClient, ok := any(client).(namespaceEventTimelineClient); ok {
			items, err := namespaceEventClient.listEvents(ctx, namespace)
			if err != nil {
				warnings = append(warnings, "events: "+err.Error())
			} else {
				events = append(events, rolloutTimelineKubernetesEvents(filterRolloutTimelineNamespaceEvents(items, deploymentName, names))...)
			}
		} else {
			for _, name := range names {
				items, err := eventClient.listEventsByInvolvedObjectName(ctx, namespace, name)
				if err != nil {
					warnings = append(warnings, "events "+name+": "+err.Error())
					continue
				}
				events = append(events, rolloutTimelineKubernetesEvents(items)...)
			}
		}
		sort.Slice(events, func(i, j int) bool {
			return strings.TrimSpace(fmt.Sprint(events[i]["timestamp"])) < strings.TrimSpace(fmt.Sprint(events[j]["timestamp"]))
		})
		result["events"] = events
	}
	events, _ := result["events"].([]map[string]any)
	if drain := rolloutTimelineDrainSummary(drainLogs, events); len(drain) > 0 {
		if probe, ok := any(client).(podPresenceTimelineClient); ok {
			warnings = append(warnings, confirmRolloutTimelinePodAbsence(ctx, probe, namespace, drain)...)
		}
		result["drain"] = drain
	}
	return result, warnings
}

func confirmRolloutTimelinePodAbsence(parent context.Context, client podPresenceTimelineClient, namespace string, drain []map[string]any) []string {
	ctx, cancel := context.WithTimeout(parent, 3*time.Second)
	defer cancel()
	checked := 0
	for i := len(drain) - 1; i >= 0; i-- {
		record := drain[i]
		pod := timelineField(record, "pod")
		if pod == "unknown" || len(validation.IsDNS1123Subdomain(pod)) != 0 ||
			rolloutDrainTimestamp(record, "old_pod_termination_started_at", "old_pod_delete_requested_at") == "" {
			continue
		}
		if checked == 10 || ctx.Err() != nil {
			return []string{"Pod absence checks were limited"}
		}
		checked++
		exists, err := client.podExists(ctx, namespace, pod)
		if err != nil {
			return []string{"could not confirm Pod absence from Kubernetes"}
		}
		if !exists {
			record["old_pod_confirmed_absent_at"] = time.Now().UTC().Format(time.RFC3339Nano)
		}
	}
	return nil
}

func filterRolloutTimelineNamespaceEvents(events []corev1.Event, deploymentName string, names []string) []corev1.Event {
	nameSet := map[string]struct{}{}
	for _, name := range names {
		name = strings.TrimSpace(name)
		if name != "" {
			nameSet[name] = struct{}{}
		}
	}
	prefix := strings.TrimSpace(deploymentName)
	out := make([]corev1.Event, 0, len(events))
	for _, event := range events {
		involvedName := strings.TrimSpace(event.InvolvedObject.Name)
		if _, ok := nameSet[involvedName]; ok {
			out = append(out, event)
			continue
		}
		if prefix != "" && strings.HasPrefix(involvedName, prefix+"-") {
			out = append(out, event)
			continue
		}
		if isDrainFinalReason(strings.TrimSpace(event.Reason)) && strings.Contains(strings.TrimSpace(event.Message), "waited_ms=") {
			if prefix == "" || strings.HasPrefix(involvedName, prefix+"-") {
				out = append(out, event)
			}
			continue
		}
		if strings.TrimSpace(event.Reason) == "SuccessfulDelete" {
			message := strings.TrimSpace(event.Message)
			if prefix != "" && strings.Contains(message, "Deleted pod: "+prefix+"-") {
				out = append(out, event)
			}
		}
	}
	return out
}

func rolloutTimelineDeployment(deployment appsv1.Deployment) map[string]any {
	return map[string]any{
		"name":                 deployment.Name,
		"generation":           deployment.Generation,
		"observed_generation":  deployment.Status.ObservedGeneration,
		"strategy":             string(deployment.Spec.Strategy.Type),
		"replicas":             ptrInt32Value(deployment.Spec.Replicas),
		"updated_replicas":     deployment.Status.UpdatedReplicas,
		"ready_replicas":       deployment.Status.ReadyReplicas,
		"available_replicas":   deployment.Status.AvailableReplicas,
		"unavailable_replicas": deployment.Status.UnavailableReplicas,
		"annotations":          deployment.Annotations,
	}
}

func rolloutTimelineReplicaSets(replicaSets []appsv1.ReplicaSet) []map[string]any {
	sort.Slice(replicaSets, func(i, j int) bool {
		return replicaSets[i].CreationTimestamp.Time.Before(replicaSets[j].CreationTimestamp.Time)
	})
	out := make([]map[string]any, 0, len(replicaSets))
	for _, rs := range replicaSets {
		out = append(out, map[string]any{
			"name":               rs.Name,
			"created_at":         rs.CreationTimestamp.Time.UTC().Format(time.RFC3339Nano),
			"revision":           rs.Annotations["deployment.kubernetes.io/revision"],
			"replicas":           ptrInt32Value(rs.Spec.Replicas),
			"current_replicas":   rs.Status.Replicas,
			"ready_replicas":     rs.Status.ReadyReplicas,
			"available_replicas": rs.Status.AvailableReplicas,
		})
	}
	return out
}

func rolloutTimelinePods(pods []kubePodInfo) []map[string]any {
	sort.Slice(pods, func(i, j int) bool {
		return pods[i].Metadata.CreationTimestamp.Before(pods[j].Metadata.CreationTimestamp)
	})
	out := make([]map[string]any, 0, len(pods))
	for _, pod := range pods {
		out = append(out, map[string]any{
			"name":       pod.Metadata.Name,
			"created_at": pod.Metadata.CreationTimestamp.UTC().Format(time.RFC3339Nano),
			"phase":      pod.Status.Phase,
			"ready":      logPodReady(pod),
			"node":       pod.Spec.NodeName,
			"pod_ip":     pod.Status.PodIP,
			"owner":      ownerReferenceFromLogPod(pod),
			"reason":     pod.Status.Reason,
			"message":    pod.Status.Message,
		})
	}
	return out
}

func rolloutTimelineEndpointSliceSummary(serviceName string, slices []discoveryv1.EndpointSlice) map[string]any {
	ready := 0
	total := 0
	for _, slice := range slices {
		for _, endpoint := range slice.Endpoints {
			addressCount := len(endpoint.Addresses)
			if addressCount == 0 {
				continue
			}
			total += addressCount
			if endpoint.Conditions.Terminating != nil && *endpoint.Conditions.Terminating {
				continue
			}
			if endpoint.Conditions.Ready == nil || *endpoint.Conditions.Ready {
				ready += addressCount
			}
		}
	}
	return map[string]any{
		"service_name":    serviceName,
		"source":          "endpointslice",
		"ready_endpoints": ready,
		"total_endpoints": total,
		"slice_count":     len(slices),
	}
}

func rolloutTimelineLegacyEndpointSummary(serviceName string, endpoints corev1.Endpoints) map[string]any {
	ready := 0
	total := 0
	for _, subset := range endpoints.Subsets {
		ready += len(subset.Addresses)
		total += len(subset.Addresses) + len(subset.NotReadyAddresses)
	}
	return map[string]any{
		"service_name":    serviceName,
		"source":          "endpoints",
		"ready_endpoints": ready,
		"total_endpoints": total,
		"slice_count":     0,
	}
}

func rolloutTimelineEventObjectNames(deploymentName string, kubernetes map[string]any) []string {
	names := map[string]struct{}{}
	if deploymentName != "" {
		names[deploymentName] = struct{}{}
	}
	if replicaSets, _ := kubernetes["replica_sets"].([]map[string]any); len(replicaSets) > 0 {
		for _, item := range replicaSets {
			if name := strings.TrimSpace(fmt.Sprint(item["name"])); name != "" {
				names[name] = struct{}{}
			}
		}
	}
	if pods, _ := kubernetes["pods"].([]map[string]any); len(pods) > 0 {
		for _, item := range pods {
			if name := strings.TrimSpace(fmt.Sprint(item["name"])); name != "" {
				names[name] = struct{}{}
			}
		}
	}
	out := make([]string, 0, len(names))
	for name := range names {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

func rolloutTimelineKubernetesEvents(events []corev1.Event) []map[string]any {
	out := make([]map[string]any, 0, len(events))
	for _, event := range events {
		ts := event.LastTimestamp.Time
		if ts.IsZero() {
			ts = event.EventTime.Time
		}
		if ts.IsZero() {
			ts = event.FirstTimestamp.Time
		}
		out = append(out, map[string]any{
			"timestamp":           ts.UTC().Format(time.RFC3339Nano),
			"type":                event.Type,
			"reason":              event.Reason,
			"message":             event.Message,
			"involved_kind":       event.InvolvedObject.Kind,
			"involved_name":       event.InvolvedObject.Name,
			"count":               event.Count,
			"reporting_component": event.ReportingController,
		})
	}
	return out
}

func rolloutTimelineDrainSummary(logs []map[string]any, events []map[string]any) []map[string]any {
	records := map[string]map[string]any{}
	ensure := func(pod string) map[string]any {
		pod = strings.TrimSpace(pod)
		if pod == "" {
			pod = "unknown"
		}
		record := records[pod]
		if record == nil {
			record = map[string]any{"pod": pod}
			records[pod] = record
		}
		return record
	}

	for _, entry := range logs {
		message := strings.TrimSpace(fmt.Sprint(entry["message"]))
		if !strings.Contains(message, "fugue_drain_") {
			continue
		}
		kv := parseRolloutDrainKeyValues(message)
		pod := firstNonEmptyString(strings.TrimSpace(fmt.Sprint(entry["pod"])), kv["pod"])
		record := ensure(pod)
		timestamp := strings.TrimSpace(fmt.Sprint(entry["timestamp"]))
		switch {
		case strings.Contains(message, "fugue_drain_start"):
			record["old_pod_drain_start"] = timestamp
			record["drain_start_message"] = truncateTimelineMessage(message)
		case strings.Contains(message, "fugue_drain_sample"):
			if previous := timelineField(record, "last_sample"); previous != "" && !rolloutTimestampBefore(previous, timestamp) {
				continue
			}
			record["last_sample"] = timestamp
			delete(record, "last_sample_active_connections")
			delete(record, "last_sample_waited_ms")
			delete(record, "last_sample_states")
			if value := kv["active_connections"]; value != "" {
				record["last_sample_active_connections"] = value
			}
			if value := kv["waited_ms"]; value != "" {
				record["last_sample_waited_ms"] = value
			}
			if value := kv["states"]; value != "" {
				record["last_sample_states"] = value
			}
			record["last_sample_message"] = truncateTimelineMessage(message)
		case strings.Contains(message, "fugue_drain_complete"):
			applyDrainFinalResult(record, timestamp, "stdout", kv)
		}
	}

	for _, event := range events {
		reason := strings.TrimSpace(fmt.Sprint(event["reason"]))
		message := strings.TrimSpace(fmt.Sprint(event["message"]))
		involvedKind := strings.TrimSpace(fmt.Sprint(event["involved_kind"]))
		involvedName := strings.TrimSpace(fmt.Sprint(event["involved_name"]))
		timestamp := strings.TrimSpace(fmt.Sprint(event["timestamp"]))
		switch {
		case involvedKind == "Pod" && isDrainFinalReason(reason) && strings.Contains(message, "waited_ms="):
			kv := parseRolloutDrainKeyValues(message)
			kv["reason"] = reason
			applyDrainFinalResult(ensure(involvedName), timestamp, "kubernetes_event", kv)
		case reason == "SuccessfulDelete" && involvedKind == "ReplicaSet" && strings.HasPrefix(message, "Deleted pod:"):
			pod := strings.TrimSpace(strings.TrimPrefix(message, "Deleted pod:"))
			if pod != "" {
				setRolloutEarliestTimestamp(ensure(pod), "old_pod_delete_requested_at", timestamp)
			}
		case reason == "Killing" && involvedKind == "Pod":
			setRolloutEarliestTimestamp(ensure(involvedName), "old_pod_termination_started_at", timestamp)
		}
	}

	out := make([]map[string]any, 0, len(records))
	for _, record := range records {
		if _, ok := record["final_reason"]; !ok {
			record["final_result_missing"] = true
		}
		out = append(out, record)
	}
	sort.Slice(out, func(i, j int) bool {
		fields := []string{"old_pod_drain_start", "last_sample", "final_time", "old_pod_termination_started_at", "old_pod_delete_requested_at"}
		left, right := rolloutDrainTimestamp(out[i], fields...), rolloutDrainTimestamp(out[j], fields...)
		if left == right {
			return timelineField(out[i], "pod") < timelineField(out[j], "pod")
		}
		return rolloutTimestampBefore(left, right)
	})
	return out
}

func timelineField(record map[string]any, key string) string {
	value, _ := record[key].(string)
	return strings.TrimSpace(value)
}

func rolloutDrainTimestamp(record map[string]any, keys ...string) string {
	for _, key := range keys {
		if ts := timelineField(record, key); ts != "" {
			return ts
		}
	}
	return ""
}

func rolloutTimestampBefore(a, b string) bool {
	left, le := time.Parse(time.RFC3339Nano, a)
	right, re := time.Parse(time.RFC3339Nano, b)
	if le != nil || re != nil {
		return a < b
	}
	return left.Before(right)
}

func setRolloutEarliestTimestamp(record map[string]any, key, timestamp string) {
	if _, err := time.Parse(time.RFC3339Nano, timestamp); err != nil {
		return
	}
	if previous := timelineField(record, key); previous == "" || rolloutTimestampBefore(timestamp, previous) {
		record[key] = timestamp
	}
}

func applyDrainFinalResult(record map[string]any, timestamp, source string, kv map[string]string) {
	if record == nil {
		return
	}
	record["final_time"] = timestamp
	if reason := strings.TrimSpace(kv["reason"]); reason != "" {
		record["final_reason"] = reason
	}
	if waited := strings.TrimSpace(kv["waited_ms"]); waited != "" {
		record["waited_ms"] = waited
	}
	if active := strings.TrimSpace(kv["active_connections"]); active != "" {
		record["active_connections"] = active
	}
	if maxActive := strings.TrimSpace(kv["max_active_connections"]); maxActive != "" {
		record["max_active_connections"] = maxActive
	}
	if observerErrors := strings.TrimSpace(kv["observer_errors"]); observerErrors != "" {
		record["observer_errors"] = observerErrors
	}
	record["final_result_source"] = source
	delete(record, "final_result_missing")
}

func isDrainFinalReason(reason string) bool {
	switch strings.TrimSpace(reason) {
	case "idle", "timeout", "context_canceled", "observer_error_open":
		return true
	default:
		return false
	}
}

func parseRolloutDrainKeyValues(message string) map[string]string {
	values := map[string]string{}
	for _, field := range strings.Fields(message) {
		key, value, ok := strings.Cut(field, "=")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		value = strings.Trim(strings.TrimSpace(value), `"`)
		if key != "" {
			values[key] = value
		}
	}
	return values
}

func truncateTimelineMessage(message string) string {
	message = strings.TrimSpace(message)
	if len(message) <= 300 {
		return message
	}
	return strings.TrimSpace(message[:300]) + "..."
}

func ptrInt32Value(value *int32) int32 {
	if value == nil {
		return 0
	}
	return *value
}
