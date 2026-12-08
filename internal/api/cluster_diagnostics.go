package api

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"fugue/internal/httpx"
	"fugue/internal/model"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	clusterProbeDefaultTimeout = 5 * time.Second
	clusterExecTimeout         = 30 * time.Second
	clusterWebSocketBodyBytes  = 4 << 10
	clusterWebSocketSampleKey  = "dGhlIHNhbXBsZSBub25jZQ=="
	clusterWebSocketSampleAck  = "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
)

func (s *Server) handleListClusterPods(w http.ResponseWriter, r *http.Request) {
	principal, ok := requirePlatformAdmin(w, r)
	if !ok {
		return
	}

	client, err := s.requireClusterNodeClient()
	if err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	defer client.closeIdleConnections()

	includeTerminated, err := readBoolQuery(r, "include_terminated", false)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}

	pods, err := client.listCorePods(
		r.Context(),
		readOptionalStringQuery(r, "namespace"),
		readOptionalStringQuery(r, "label_selector"),
	)
	if err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, err.Error())
		return
	}

	nodeName := readOptionalStringQuery(r, "node")
	out := make([]model.ClusterPod, 0, len(pods))
	for _, pod := range pods {
		if nodeName != "" && !strings.EqualFold(strings.TrimSpace(pod.Spec.NodeName), nodeName) {
			continue
		}
		if !includeTerminated {
			switch pod.Status.Phase {
			case corev1.PodSucceeded, corev1.PodFailed:
				continue
			}
		}
		out = append(out, clusterPodFromCore(pod))
	}
	sortClusterPods(out)

	s.appendAudit(principal, "cluster.pods.list", "cluster", "pods", principal.TenantID, map[string]string{
		"namespace": readOptionalStringQuery(r, "namespace"),
		"node":      nodeName,
	})
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"cluster_pods": out})
}

func (s *Server) handleListClusterEvents(w http.ResponseWriter, r *http.Request) {
	principal, ok := requirePlatformAdmin(w, r)
	if !ok {
		return
	}

	client, err := s.requireClusterNodeClient()
	if err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	defer client.closeIdleConnections()

	limit, err := readIntQuery(r, "limit", 0)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}

	events, err := client.listClusterEvents(r.Context(), readOptionalStringQuery(r, "namespace"))
	if err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, err.Error())
		return
	}

	filterKind := strings.TrimSpace(readOptionalStringQuery(r, "kind"))
	filterName := strings.TrimSpace(readOptionalStringQuery(r, "name"))
	filterType := strings.TrimSpace(readOptionalStringQuery(r, "type"))
	filterReason := strings.TrimSpace(readOptionalStringQuery(r, "reason"))

	out := make([]model.ClusterEvent, 0, len(events))
	for _, event := range events {
		if filterKind != "" && !strings.EqualFold(strings.TrimSpace(event.InvolvedObject.Kind), filterKind) {
			continue
		}
		if filterName != "" && !strings.EqualFold(strings.TrimSpace(event.InvolvedObject.Name), filterName) {
			continue
		}
		if filterType != "" && !strings.EqualFold(strings.TrimSpace(event.Type), filterType) {
			continue
		}
		if filterReason != "" && !strings.EqualFold(strings.TrimSpace(event.Reason), filterReason) {
			continue
		}
		out = append(out, clusterEventFromCore(event))
	}

	sort.Slice(out, func(i, j int) bool {
		left := clusterEventSortTime(out[i])
		right := clusterEventSortTime(out[j])
		if !left.Equal(right) {
			return left.After(right)
		}
		if out[i].Namespace != out[j].Namespace {
			return out[i].Namespace < out[j].Namespace
		}
		if out[i].ObjectKind != out[j].ObjectKind {
			return out[i].ObjectKind < out[j].ObjectKind
		}
		if out[i].ObjectName != out[j].ObjectName {
			return out[i].ObjectName < out[j].ObjectName
		}
		return out[i].Name < out[j].Name
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}

	s.appendAudit(principal, "cluster.events.list", "cluster", "events", principal.TenantID, map[string]string{
		"namespace": readOptionalStringQuery(r, "namespace"),
		"kind":      filterKind,
		"name":      filterName,
	})
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"events": out})
}

func (s *Server) handleGetClusterLogs(w http.ResponseWriter, r *http.Request) {
	principal, ok := requirePlatformAdmin(w, r)
	if !ok {
		return
	}

	namespace := strings.TrimSpace(readOptionalStringQuery(r, "namespace"))
	podName := strings.TrimSpace(readOptionalStringQuery(r, "pod"))
	if namespace == "" || podName == "" {
		httpx.WriteError(w, http.StatusBadRequest, "namespace and pod are required")
		return
	}

	tailLines, err := readIntQuery(r, "tail_lines", 200)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	previous, err := readBoolQuery(r, "previous", false)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}

	logClient, err := s.newLogsClient(namespace)
	if err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, err.Error())
		return
	}

	logs, err := logClient.readPodLogs(r.Context(), namespace, podName, kubeLogOptions{
		Container: strings.TrimSpace(readOptionalStringQuery(r, "container")),
		TailLines: tailLines,
		Previous:  previous,
	})
	if err != nil {
		writeKubeReadError(w, err)
		return
	}

	containerName := strings.TrimSpace(readOptionalStringQuery(r, "container"))
	s.appendAudit(principal, "cluster.logs.read", "pod", namespace+"/"+podName, principal.TenantID, map[string]string{
		"namespace": namespace,
		"pod":       podName,
		"container": containerName,
	})
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"namespace": namespace,
		"pod":       podName,
		"container": containerName,
		"logs":      logs,
	})
}

func (s *Server) handleExecClusterPod(w http.ResponseWriter, r *http.Request) {
	principal, ok := requirePlatformAdmin(w, r)
	if !ok {
		return
	}

	var req struct {
		Namespace    string   `json:"namespace"`
		Pod          string   `json:"pod"`
		Container    string   `json:"container"`
		Command      []string `json:"command"`
		Retries      int      `json:"retries"`
		RetryDelayMS int      `json:"retry_delay_ms"`
		TimeoutMS    int      `json:"timeout_ms"`
	}
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	req.Namespace = strings.TrimSpace(req.Namespace)
	req.Pod = strings.TrimSpace(req.Pod)
	req.Container = strings.TrimSpace(req.Container)
	req.Command = trimStringSlice(req.Command)
	if req.Namespace == "" || req.Pod == "" || len(req.Command) == 0 {
		httpx.WriteError(w, http.StatusBadRequest, "namespace, pod, and command are required")
		return
	}
	if req.Retries < 0 {
		httpx.WriteError(w, http.StatusBadRequest, "retries cannot be negative")
		return
	}
	if req.RetryDelayMS < 0 {
		httpx.WriteError(w, http.StatusBadRequest, "retry_delay_ms cannot be negative")
		return
	}
	if req.TimeoutMS < 0 {
		httpx.WriteError(w, http.StatusBadRequest, "timeout_ms cannot be negative")
		return
	}

	runner := s.filesystemExecRunner
	if runner == nil {
		runner = kubeFilesystemExecRunner{}
	}
	timeout := clusterExecTimeout
	if req.TimeoutMS > 0 {
		timeout = time.Duration(req.TimeoutMS) * time.Millisecond
	}
	output, attempts, err := runClusterExecWithRetries(
		r.Context(),
		runner,
		req.Namespace,
		req.Pod,
		req.Container,
		req.Command,
		req.Retries,
		time.Duration(req.RetryDelayMS)*time.Millisecond,
		timeout,
	)
	if err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, err.Error())
		return
	}

	s.appendAudit(principal, "cluster.exec", "pod", req.Namespace+"/"+req.Pod, principal.TenantID, map[string]string{
		"namespace": req.Namespace,
		"pod":       req.Pod,
		"container": req.Container,
		"command":   strings.Join(req.Command, " "),
	})
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"namespace":     req.Namespace,
		"pod":           req.Pod,
		"container":     req.Container,
		"command":       req.Command,
		"output":        string(output),
		"attempt_count": attempts,
	})
}

func (s *Server) handleResolveClusterDNS(w http.ResponseWriter, r *http.Request) {
	principal, ok := requirePlatformAdmin(w, r)
	if !ok {
		return
	}

	recordType := strings.TrimSpace(readOptionalStringQuery(r, "type"))
	if recordType == "" {
		recordType = "A"
	}
	result, err := resolveClusterDNS(
		r.Context(),
		strings.TrimSpace(readOptionalStringQuery(r, "name")),
		strings.TrimSpace(readOptionalStringQuery(r, "server")),
		recordType,
		clusterProbeDefaultTimeout,
	)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	s.appendAudit(principal, "cluster.dns.resolve", "cluster", result.Name, principal.TenantID, map[string]string{
		"name":        result.Name,
		"record_type": result.RecordType,
		"server":      result.Server,
	})
	httpx.WriteJSON(w, http.StatusOK, result)
}

func (s *Server) handleConnectClusterNetwork(w http.ResponseWriter, r *http.Request) {
	principal, ok := requirePlatformAdmin(w, r)
	if !ok {
		return
	}

	timeout, err := readDurationMillisQuery(r, "timeout_ms", clusterProbeDefaultTimeout)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	result, err := probeClusterNetwork(
		r.Context(),
		strings.TrimSpace(readOptionalStringQuery(r, "target")),
		timeout,
	)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	s.appendAudit(principal, "cluster.net.connect", "cluster", result.Target, principal.TenantID, map[string]string{
		"target": result.Target,
	})
	httpx.WriteJSON(w, http.StatusOK, result)
}

func (s *Server) handleProbeClusterWebSocket(w http.ResponseWriter, r *http.Request) {
	principal, ok := requirePlatformAdmin(w, r)
	if !ok {
		return
	}

	var req struct {
		AppID     string            `json:"app_id"`
		Path      string            `json:"path"`
		Headers   map[string]string `json:"headers"`
		TimeoutMS int               `json:"timeout_ms"`
	}
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	req.AppID = strings.TrimSpace(req.AppID)
	if req.AppID == "" {
		httpx.WriteError(w, http.StatusBadRequest, "app_id is required")
		return
	}

	timeout := clusterProbeDefaultTimeout
	if req.TimeoutMS > 0 {
		timeout = time.Duration(req.TimeoutMS) * time.Millisecond
	}

	app, err := s.store.GetApp(req.AppID)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	result, err := s.probeClusterWebSocket(r.Context(), app, req.Path, req.Headers, timeout)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}

	s.appendAudit(principal, "cluster.net.websocket", "app", app.ID, app.TenantID, map[string]string{
		"path":            result.Path,
		"conclusion_code": result.ConclusionCode,
	})
	httpx.WriteJSON(w, http.StatusOK, result)
}

func (s *Server) handleProbeClusterTLS(w http.ResponseWriter, r *http.Request) {
	principal, ok := requirePlatformAdmin(w, r)
	if !ok {
		return
	}

	timeout, err := readDurationMillisQuery(r, "timeout_ms", clusterProbeDefaultTimeout)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	result, err := probeClusterTLS(
		r.Context(),
		strings.TrimSpace(readOptionalStringQuery(r, "target")),
		strings.TrimSpace(readOptionalStringQuery(r, "server_name")),
		timeout,
	)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	s.appendAudit(principal, "cluster.tls.probe", "cluster", result.Target, principal.TenantID, map[string]string{
		"target":      result.Target,
		"server_name": result.ServerName,
	})
	httpx.WriteJSON(w, http.StatusOK, result)
}

func (s *Server) handleGetClusterWorkload(w http.ResponseWriter, r *http.Request) {
	principal, ok := requirePlatformAdmin(w, r)
	if !ok {
		return
	}

	client, err := s.requireClusterNodeClient()
	if err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	defer client.closeIdleConnections()

	workload, err := client.readClusterWorkloadDetail(
		r.Context(),
		r.PathValue("namespace"),
		r.PathValue("kind"),
		r.PathValue("name"),
	)
	if err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, err.Error())
		return
	}

	s.appendAudit(principal, "cluster.workload.read", "workload", workload.Namespace+"/"+workload.Kind+"/"+workload.Name, principal.TenantID, nil)
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"workload": workload})
}

func (s *Server) handleGetClusterService(w http.ResponseWriter, r *http.Request) {
	principal, ok := requirePlatformAdmin(w, r)
	if !ok {
		return
	}

	client, err := s.requireClusterNodeClient()
	if err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	defer client.closeIdleConnections()

	service, err := client.readClusterServiceDetail(
		r.Context(),
		r.PathValue("namespace"),
		r.PathValue("name"),
	)
	if err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, err.Error())
		return
	}

	s.appendAudit(principal, "cluster.service.read", "service", service.Namespace+"/"+service.Name, principal.TenantID, nil)
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"service": service})
}

func (s *Server) handleGetClusterRolloutStatus(w http.ResponseWriter, r *http.Request) {
	principal, ok := requirePlatformAdmin(w, r)
	if !ok {
		return
	}

	client, err := s.requireClusterNodeClient()
	if err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	defer client.closeIdleConnections()

	workload, err := client.readClusterWorkloadDetail(
		r.Context(),
		r.PathValue("namespace"),
		r.PathValue("kind"),
		r.PathValue("name"),
	)
	if err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, err.Error())
		return
	}

	rollout := rolloutStatusFromWorkload(workload)
	s.appendAudit(principal, "cluster.rollout.status", "workload", workload.Namespace+"/"+workload.Kind+"/"+workload.Name, principal.TenantID, nil)
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"rollout": rollout})
}

func (s *Server) probeClusterWebSocket(ctx context.Context, app model.App, requestPath string, headers map[string]string, timeout time.Duration) (model.ClusterWebSocketProbeResult, error) {
	normalizedPath, err := normalizeClusterWebSocketPath(requestPath)
	if err != nil {
		return model.ClusterWebSocketProbeResult{}, err
	}
	if timeout <= 0 {
		timeout = clusterProbeDefaultTimeout
	}

	result := model.ClusterWebSocketProbeResult{
		AppID:       app.ID,
		AppName:     app.Name,
		Path:        normalizedPath,
		ObservedAt:  time.Now().UTC(),
		Service:     model.ClusterWebSocketProbeAttempt{Target: "service"},
		PublicRoute: model.ClusterWebSocketProbeAttempt{Target: "public_route"},
	}

	if model.AppHasClusterService(app.Spec) {
		serviceURL, buildErr := buildClusterWebSocketURL(s.serviceURLForApp(ctx, app), normalizedPath)
		if buildErr != nil {
			result.Service.Error = buildErr.Error()
		} else {
			result.Service = s.probeClusterWebSocketAttempt(ctx, "service", serviceURL, headers, timeout)
		}
	} else {
		result.Service.Error = "app does not expose a cluster service"
	}

	publicBaseURL := clusterWebSocketPublicBaseURL(app)
	result.RouteConfigured = publicBaseURL != ""
	if result.RouteConfigured {
		publicURL, buildErr := buildClusterWebSocketURL(publicBaseURL, normalizedPath)
		if buildErr != nil {
			result.PublicRoute.Error = buildErr.Error()
		} else {
			result.PublicRoute = s.probeClusterWebSocketAttempt(ctx, "public_route", publicURL, headers, timeout)
		}
	} else {
		result.PublicRoute.Error = "app does not have a public route"
	}

	result.ConclusionCode, result.Conclusion = explainClusterWebSocketProbe(result)
	return result, nil
}

func requirePlatformAdmin(w http.ResponseWriter, r *http.Request) (model.Principal, bool) {
	return requirePlatformAdminMessage(w, r, "platform admin required")
}

func requirePlatformAdminMessage(w http.ResponseWriter, r *http.Request, message string) (model.Principal, bool) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() {
		httpx.WriteError(w, http.StatusForbidden, message)
		return model.Principal{}, false
	}
	return principal, true
}

func requireAppObservabilityRead(w http.ResponseWriter, r *http.Request) (model.Principal, bool) {
	principal := mustPrincipal(r)
	if !principalCanReadAppObservability(principal) {
		httpx.WriteError(w, http.StatusForbidden, "missing app.observability.read scope")
		return model.Principal{}, false
	}
	return principal, true
}

func requireAppWriteOrDeploy(w http.ResponseWriter, r *http.Request) (model.Principal, bool) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("app.write") && !principal.HasScope("app.deploy") {
		httpx.WriteError(w, http.StatusForbidden, "missing app.write or app.deploy scope")
		return model.Principal{}, false
	}
	return principal, true
}

func (s *Server) requireClusterNodeClient() (*clusterNodeClient, error) {
	clientFactory := s.newClusterNodeClient
	if clientFactory == nil {
		clientFactory = newClusterNodeClient
	}
	return clientFactory()
}

func (c *clusterNodeClient) listCorePods(ctx context.Context, namespace, selector string) ([]corev1.Pod, error) {
	query := url.Values{}
	if strings.TrimSpace(selector) != "" {
		query.Set("labelSelector", strings.TrimSpace(selector))
	}

	var pods corev1.PodList
	apiPath := "/api/v1/pods"
	if ns := strings.TrimSpace(namespace); ns != "" {
		apiPath = "/api/v1/namespaces/" + url.PathEscape(ns) + "/pods"
	}
	if encoded := query.Encode(); encoded != "" {
		apiPath += "?" + encoded
	}
	if err := c.doJSON(ctx, http.MethodGet, apiPath, &pods); err != nil {
		return nil, err
	}
	return pods.Items, nil
}

func (c *clusterNodeClient) listCoreEvents(ctx context.Context, namespace string) ([]corev1.Event, error) {
	var events corev1.EventList
	apiPath := "/api/v1/events"
	if ns := strings.TrimSpace(namespace); ns != "" {
		apiPath = "/api/v1/namespaces/" + url.PathEscape(ns) + "/events"
	}
	if err := c.doJSON(ctx, http.MethodGet, apiPath, &events); err != nil {
		return nil, err
	}
	return events.Items, nil
}

func (c *clusterNodeClient) listEventsV1(ctx context.Context, namespace string) ([]eventsv1.Event, error) {
	var events eventsv1.EventList
	apiPath := "/apis/events.k8s.io/v1/events"
	if ns := strings.TrimSpace(namespace); ns != "" {
		apiPath = "/apis/events.k8s.io/v1/namespaces/" + url.PathEscape(ns) + "/events"
	}
	if err := c.doJSON(ctx, http.MethodGet, apiPath, &events); err != nil {
		return nil, err
	}
	return events.Items, nil
}

func (c *clusterNodeClient) listClusterEvents(ctx context.Context, namespace string) ([]corev1.Event, error) {
	events, err := c.listCoreEvents(ctx, namespace)
	if err == nil {
		return events, nil
	}
	if !isForbiddenStatusError(err) {
		return nil, err
	}

	eventsV1, fallbackErr := c.listEventsV1(ctx, namespace)
	if fallbackErr != nil {
		if isForbiddenStatusError(fallbackErr) {
			return nil, fmt.Errorf("cluster events access is forbidden in both core/v1 and events.k8s.io/v1")
		}
		return nil, fallbackErr
	}

	converted := make([]corev1.Event, 0, len(eventsV1))
	for _, event := range eventsV1 {
		converted = append(converted, coreEventFromEventsV1(event))
	}
	return converted, nil
}

func (c *clusterNodeClient) readCoreService(ctx context.Context, namespace, name string) (corev1.Service, error) {
	namespace = strings.TrimSpace(namespace)
	name = strings.TrimSpace(name)
	if namespace == "" || name == "" {
		return corev1.Service{}, fmt.Errorf("namespace and name are required")
	}
	var service corev1.Service
	apiPath := "/api/v1/namespaces/" + url.PathEscape(namespace) + "/services/" + url.PathEscape(name)
	if err := c.doJSON(ctx, http.MethodGet, apiPath, &service); err != nil {
		return corev1.Service{}, err
	}
	return service, nil
}

func (c *clusterNodeClient) readCoreEndpoints(ctx context.Context, namespace, name string) (corev1.Endpoints, error) {
	namespace = strings.TrimSpace(namespace)
	name = strings.TrimSpace(name)
	if namespace == "" || name == "" {
		return corev1.Endpoints{}, fmt.Errorf("namespace and name are required")
	}
	var endpoints corev1.Endpoints
	apiPath := "/api/v1/namespaces/" + url.PathEscape(namespace) + "/endpoints/" + url.PathEscape(name)
	if err := c.doJSON(ctx, http.MethodGet, apiPath, &endpoints); err != nil {
		return corev1.Endpoints{}, err
	}
	return endpoints, nil
}

func (c *clusterNodeClient) readClusterServiceDetail(ctx context.Context, namespace, name string) (model.ClusterServiceDetail, error) {
	service, err := c.readCoreService(ctx, namespace, name)
	if err != nil {
		return model.ClusterServiceDetail{}, err
	}

	detail := model.ClusterServiceDetail{
		Namespace:    strings.TrimSpace(service.Namespace),
		Name:         strings.TrimSpace(service.Name),
		Type:         string(service.Spec.Type),
		ClusterIP:    strings.TrimSpace(service.Spec.ClusterIP),
		ExternalName: strings.TrimSpace(service.Spec.ExternalName),
		Selector:     cloneStringMap(service.Spec.Selector),
		Labels:       cloneStringMap(service.Labels),
		Annotations:  cloneStringMap(service.Annotations),
		Ports:        clusterServicePorts(service.Spec.Ports),
		Endpoints:    []model.ClusterServiceEndpoint{},
	}

	endpoints, err := c.readCoreEndpoints(ctx, namespace, name)
	if err != nil {
		if isKubeNotFound(err) {
			return detail, nil
		}
		return model.ClusterServiceDetail{}, err
	}

	detail.Endpoints = clusterServiceEndpoints(endpoints.Subsets)
	return detail, nil
}

func clusterServicePorts(ports []corev1.ServicePort) []model.ClusterServicePort {
	if len(ports) == 0 {
		return nil
	}
	out := make([]model.ClusterServicePort, 0, len(ports))
	for _, port := range ports {
		out = append(out, model.ClusterServicePort{
			Name:       strings.TrimSpace(port.Name),
			Port:       port.Port,
			Protocol:   string(port.Protocol),
			TargetPort: strings.TrimSpace(port.TargetPort.String()),
		})
	}
	return out
}

func clusterServiceEndpoints(subsets []corev1.EndpointSubset) []model.ClusterServiceEndpoint {
	if len(subsets) == 0 {
		return nil
	}
	out := make([]model.ClusterServiceEndpoint, 0)
	appendAddress := func(address corev1.EndpointAddress, ready bool) {
		nodeName := ""
		if address.NodeName != nil {
			nodeName = strings.TrimSpace(*address.NodeName)
		}
		entry := model.ClusterServiceEndpoint{
			IP:       strings.TrimSpace(address.IP),
			NodeName: nodeName,
			Ready:    ready,
		}
		if address.TargetRef != nil {
			entry.TargetKind = strings.TrimSpace(address.TargetRef.Kind)
			entry.TargetName = strings.TrimSpace(address.TargetRef.Name)
			entry.TargetNamespace = strings.TrimSpace(address.TargetRef.Namespace)
			if strings.EqualFold(entry.TargetKind, "Pod") {
				entry.Pod = entry.TargetName
			}
		}
		out = append(out, entry)
	}
	for _, subset := range subsets {
		for _, address := range subset.Addresses {
			appendAddress(address, true)
		}
		for _, address := range subset.NotReadyAddresses {
			appendAddress(address, false)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Ready != out[j].Ready {
			return out[i].Ready
		}
		if out[i].Pod != out[j].Pod {
			return out[i].Pod < out[j].Pod
		}
		if out[i].TargetName != out[j].TargetName {
			return out[i].TargetName < out[j].TargetName
		}
		return out[i].IP < out[j].IP
	})
	return out
}

func (c *clusterNodeClient) readClusterWorkloadDetail(
	ctx context.Context,
	namespace string,
	kind string,
	name string,
) (model.ClusterWorkloadDetail, error) {
	namespace = strings.TrimSpace(namespace)
	name = strings.TrimSpace(name)
	kind, err := normalizeClusterWorkloadKind(kind)
	if err != nil {
		return model.ClusterWorkloadDetail{}, err
	}
	if namespace == "" || name == "" {
		return model.ClusterWorkloadDetail{}, fmt.Errorf("namespace and name are required")
	}

	switch kind {
	case "deployment":
		var workload appsv1.Deployment
		if err := c.doJSON(ctx, http.MethodGet, clusterWorkloadAPIPath(namespace, kind, name), &workload); err != nil {
			return model.ClusterWorkloadDetail{}, err
		}
		return c.clusterWorkloadDetailForDeployment(ctx, workload)
	case "daemonset":
		var workload appsv1.DaemonSet
		if err := c.doJSON(ctx, http.MethodGet, clusterWorkloadAPIPath(namespace, kind, name), &workload); err != nil {
			return model.ClusterWorkloadDetail{}, err
		}
		return c.clusterWorkloadDetailForDaemonSet(ctx, workload)
	case "statefulset":
		var workload appsv1.StatefulSet
		if err := c.doJSON(ctx, http.MethodGet, clusterWorkloadAPIPath(namespace, kind, name), &workload); err != nil {
			return model.ClusterWorkloadDetail{}, err
		}
		return c.clusterWorkloadDetailForStatefulSet(ctx, workload)
	case "pod":
		var workload corev1.Pod
		if err := c.doJSON(ctx, http.MethodGet, clusterWorkloadAPIPath(namespace, kind, name), &workload); err != nil {
			return model.ClusterWorkloadDetail{}, err
		}
		return clusterWorkloadDetailForPod(workload), nil
	default:
		return model.ClusterWorkloadDetail{}, fmt.Errorf("unsupported workload kind %q", kind)
	}
}

func (c *clusterNodeClient) clusterWorkloadDetailForDeployment(ctx context.Context, workload appsv1.Deployment) (model.ClusterWorkloadDetail, error) {
	selector, pods, err := c.loadWorkloadPods(ctx, workload.Namespace, workload.Spec.Selector)
	if err != nil {
		return model.ClusterWorkloadDetail{}, err
	}
	manifest, err := manifestMap(workload)
	if err != nil {
		return model.ClusterWorkloadDetail{}, err
	}
	return model.ClusterWorkloadDetail{
		APIVersion:        workload.APIVersion,
		Kind:              workload.Kind,
		Namespace:         workload.Namespace,
		Name:              workload.Name,
		Selector:          selector,
		Labels:            cloneStringMap(workload.Labels),
		Annotations:       cloneStringMap(workload.Annotations),
		NodeSelector:      cloneStringMap(workload.Spec.Template.Spec.NodeSelector),
		Tolerations:       formatTolerations(workload.Spec.Template.Spec.Tolerations),
		Containers:        workloadContainers(workload.Spec.Template.Spec.Containers),
		InitContainers:    workloadContainers(workload.Spec.Template.Spec.InitContainers),
		DesiredReplicas:   workload.Spec.Replicas,
		ReadyReplicas:     int32Ptr(workload.Status.ReadyReplicas),
		UpdatedReplicas:   int32Ptr(workload.Status.UpdatedReplicas),
		AvailableReplicas: int32Ptr(workload.Status.AvailableReplicas),
		CurrentReplicas:   int32Ptr(workload.Status.Replicas),
		Conditions:        deploymentConditions(workload.Status.Conditions),
		Pods:              pods,
		Manifest:          manifest,
	}, nil
}

func (c *clusterNodeClient) clusterWorkloadDetailForDaemonSet(ctx context.Context, workload appsv1.DaemonSet) (model.ClusterWorkloadDetail, error) {
	selector, pods, err := c.loadWorkloadPods(ctx, workload.Namespace, workload.Spec.Selector)
	if err != nil {
		return model.ClusterWorkloadDetail{}, err
	}
	manifest, err := manifestMap(workload)
	if err != nil {
		return model.ClusterWorkloadDetail{}, err
	}
	return model.ClusterWorkloadDetail{
		APIVersion:        workload.APIVersion,
		Kind:              workload.Kind,
		Namespace:         workload.Namespace,
		Name:              workload.Name,
		Selector:          selector,
		Labels:            cloneStringMap(workload.Labels),
		Annotations:       cloneStringMap(workload.Annotations),
		NodeSelector:      cloneStringMap(workload.Spec.Template.Spec.NodeSelector),
		Tolerations:       formatTolerations(workload.Spec.Template.Spec.Tolerations),
		Containers:        workloadContainers(workload.Spec.Template.Spec.Containers),
		InitContainers:    workloadContainers(workload.Spec.Template.Spec.InitContainers),
		DesiredReplicas:   int32Ptr(workload.Status.DesiredNumberScheduled),
		ReadyReplicas:     int32Ptr(workload.Status.NumberReady),
		UpdatedReplicas:   int32Ptr(workload.Status.UpdatedNumberScheduled),
		AvailableReplicas: int32Ptr(workload.Status.NumberAvailable),
		CurrentReplicas:   int32Ptr(workload.Status.CurrentNumberScheduled),
		Conditions:        daemonSetConditions(workload.Status.Conditions),
		Pods:              pods,
		Manifest:          manifest,
	}, nil
}

func (c *clusterNodeClient) clusterWorkloadDetailForStatefulSet(ctx context.Context, workload appsv1.StatefulSet) (model.ClusterWorkloadDetail, error) {
	selector, pods, err := c.loadWorkloadPods(ctx, workload.Namespace, workload.Spec.Selector)
	if err != nil {
		return model.ClusterWorkloadDetail{}, err
	}
	manifest, err := manifestMap(workload)
	if err != nil {
		return model.ClusterWorkloadDetail{}, err
	}
	return model.ClusterWorkloadDetail{
		APIVersion:        workload.APIVersion,
		Kind:              workload.Kind,
		Namespace:         workload.Namespace,
		Name:              workload.Name,
		Selector:          selector,
		Labels:            cloneStringMap(workload.Labels),
		Annotations:       cloneStringMap(workload.Annotations),
		NodeSelector:      cloneStringMap(workload.Spec.Template.Spec.NodeSelector),
		Tolerations:       formatTolerations(workload.Spec.Template.Spec.Tolerations),
		Containers:        workloadContainers(workload.Spec.Template.Spec.Containers),
		InitContainers:    workloadContainers(workload.Spec.Template.Spec.InitContainers),
		DesiredReplicas:   workload.Spec.Replicas,
		ReadyReplicas:     int32Ptr(workload.Status.ReadyReplicas),
		UpdatedReplicas:   int32Ptr(workload.Status.UpdatedReplicas),
		AvailableReplicas: int32Ptr(workload.Status.AvailableReplicas),
		CurrentReplicas:   int32Ptr(workload.Status.CurrentReplicas),
		Conditions:        statefulSetConditions(workload.Status.Conditions),
		Pods:              pods,
		Manifest:          manifest,
	}, nil
}

func clusterWorkloadDetailForPod(workload corev1.Pod) model.ClusterWorkloadDetail {
	manifest, _ := manifestMap(workload)
	return model.ClusterWorkloadDetail{
		APIVersion:     workload.APIVersion,
		Kind:           workload.Kind,
		Namespace:      workload.Namespace,
		Name:           workload.Name,
		Labels:         cloneStringMap(workload.Labels),
		Annotations:    cloneStringMap(workload.Annotations),
		NodeSelector:   cloneStringMap(workload.Spec.NodeSelector),
		Tolerations:    formatTolerations(workload.Spec.Tolerations),
		Containers:     workloadContainers(workload.Spec.Containers),
		InitContainers: workloadContainers(workload.Spec.InitContainers),
		Conditions:     podConditions(workload.Status.Conditions),
		Pods:           []model.ClusterPod{clusterPodFromCore(workload)},
		Manifest:       manifest,
	}
}

func (c *clusterNodeClient) loadWorkloadPods(
	ctx context.Context,
	namespace string,
	selector *metav1.LabelSelector,
) (string, []model.ClusterPod, error) {
	if selector == nil {
		return "", nil, nil
	}
	compiled, err := metav1.LabelSelectorAsSelector(selector)
	if err != nil {
		return "", nil, fmt.Errorf("build workload selector: %w", err)
	}
	selectorText := compiled.String()
	if selectorText == "" {
		return "", nil, nil
	}
	pods, err := c.listCorePods(ctx, namespace, selectorText)
	if err != nil {
		return "", nil, fmt.Errorf("list workload pods: %w", err)
	}
	out := make([]model.ClusterPod, 0, len(pods))
	for _, pod := range pods {
		out = append(out, clusterPodFromCore(pod))
	}
	sortClusterPods(out)
	return selectorText, out, nil
}

func clusterWorkloadAPIPath(namespace, kind, name string) string {
	namespace = url.PathEscape(strings.TrimSpace(namespace))
	name = url.PathEscape(strings.TrimSpace(name))
	switch kind {
	case "deployment":
		return "/apis/apps/v1/namespaces/" + namespace + "/deployments/" + name
	case "daemonset":
		return "/apis/apps/v1/namespaces/" + namespace + "/daemonsets/" + name
	case "statefulset":
		return "/apis/apps/v1/namespaces/" + namespace + "/statefulsets/" + name
	case "pod":
		return "/api/v1/namespaces/" + namespace + "/pods/" + name
	default:
		return ""
	}
}

func normalizeClusterWorkloadKind(kind string) (string, error) {
	switch strings.TrimSpace(strings.ToLower(kind)) {
	case "deployment", "deploy", "deployments":
		return "deployment", nil
	case "daemonset", "daemonsets", "ds":
		return "daemonset", nil
	case "statefulset", "statefulsets", "sts":
		return "statefulset", nil
	case "pod", "pods":
		return "pod", nil
	default:
		return "", fmt.Errorf("unsupported workload kind %q", kind)
	}
}

func sortClusterPods(pods []model.ClusterPod) {
	sort.Slice(pods, func(i, j int) bool {
		if pods[i].Namespace != pods[j].Namespace {
			return pods[i].Namespace < pods[j].Namespace
		}
		if pods[i].NodeName != pods[j].NodeName {
			return pods[i].NodeName < pods[j].NodeName
		}
		return pods[i].Name < pods[j].Name
	})
}

func clusterPodFromCore(pod corev1.Pod) model.ClusterPod {
	out := model.ClusterPod{
		Namespace:  strings.TrimSpace(pod.Namespace),
		Name:       strings.TrimSpace(pod.Name),
		Phase:      string(pod.Status.Phase),
		NodeName:   strings.TrimSpace(pod.Spec.NodeName),
		PodIP:      strings.TrimSpace(pod.Status.PodIP),
		HostIP:     strings.TrimSpace(pod.Status.HostIP),
		QOSClass:   string(pod.Status.QOSClass),
		Labels:     cloneStringMap(pod.Labels),
		Ready:      podReady(pod),
		StartTime:  cloneOptionalTime(pod.Status.StartTime),
		Containers: podContainers(pod),
	}
	if len(pod.OwnerReferences) > 0 {
		out.Owner = &model.ClusterPodOwner{
			Kind: strings.TrimSpace(pod.OwnerReferences[0].Kind),
			Name: strings.TrimSpace(pod.OwnerReferences[0].Name),
		}
	}
	return out
}

func podContainers(pod corev1.Pod) []model.ClusterPodContainer {
	specImages := make(map[string]string, len(pod.Spec.InitContainers)+len(pod.Spec.Containers))
	for _, container := range pod.Spec.InitContainers {
		specImages[container.Name] = container.Image
	}
	for _, container := range pod.Spec.Containers {
		specImages[container.Name] = container.Image
	}

	out := make([]model.ClusterPodContainer, 0, len(pod.Status.InitContainerStatuses)+len(pod.Status.ContainerStatuses))
	appendStatus := func(status corev1.ContainerStatus) {
		state, reason, message := podContainerState(status)
		out = append(out, model.ClusterPodContainer{
			Name:         strings.TrimSpace(status.Name),
			Image:        firstNonEmptyString(specImages[status.Name], status.Image),
			ImageID:      strings.TrimSpace(status.ImageID),
			Ready:        status.Ready,
			RestartCount: status.RestartCount,
			State:        state,
			Reason:       reason,
			Message:      message,
		})
	}
	for _, status := range pod.Status.InitContainerStatuses {
		appendStatus(status)
	}
	for _, status := range pod.Status.ContainerStatuses {
		appendStatus(status)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Name < out[j].Name
	})
	return out
}

func podContainerState(status corev1.ContainerStatus) (string, string, string) {
	switch {
	case status.State.Running != nil:
		return "running", "", ""
	case status.State.Waiting != nil:
		return "waiting", strings.TrimSpace(status.State.Waiting.Reason), strings.TrimSpace(status.State.Waiting.Message)
	case status.State.Terminated != nil:
		return "terminated", strings.TrimSpace(status.State.Terminated.Reason), strings.TrimSpace(status.State.Terminated.Message)
	default:
		return "unknown", "", ""
	}
}

func podReady(pod corev1.Pod) bool {
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}

func clusterEventFromCore(event corev1.Event) model.ClusterEvent {
	return model.ClusterEvent{
		Namespace:       strings.TrimSpace(event.Namespace),
		Name:            strings.TrimSpace(event.Name),
		Type:            strings.TrimSpace(event.Type),
		Reason:          strings.TrimSpace(event.Reason),
		Message:         strings.TrimSpace(event.Message),
		ObjectKind:      strings.TrimSpace(event.InvolvedObject.Kind),
		ObjectName:      strings.TrimSpace(event.InvolvedObject.Name),
		ObjectNamespace: strings.TrimSpace(event.InvolvedObject.Namespace),
		Count:           event.Count,
		FirstTimestamp:  nonZeroTime(event.FirstTimestamp.Time),
		LastTimestamp:   nonZeroTime(event.LastTimestamp.Time),
		EventTime:       nonZeroTime(event.EventTime.Time),
	}
}

func coreEventFromEventsV1(event eventsv1.Event) corev1.Event {
	out := corev1.Event{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: strings.TrimSpace(event.Namespace),
			Name:      strings.TrimSpace(event.Name),
		},
		Type:    strings.TrimSpace(event.Type),
		Reason:  strings.TrimSpace(event.Reason),
		Message: strings.TrimSpace(event.Note),
		InvolvedObject: corev1.ObjectReference{
			Kind:      strings.TrimSpace(event.Regarding.Kind),
			Namespace: strings.TrimSpace(event.Regarding.Namespace),
			Name:      strings.TrimSpace(event.Regarding.Name),
		},
		EventTime: event.EventTime,
	}
	if event.DeprecatedCount > 0 {
		out.Count = event.DeprecatedCount
	}
	if !event.DeprecatedFirstTimestamp.IsZero() {
		out.FirstTimestamp = event.DeprecatedFirstTimestamp
	}
	if !event.DeprecatedLastTimestamp.IsZero() {
		out.LastTimestamp = event.DeprecatedLastTimestamp
	}
	return out
}

func clusterEventSortTime(event model.ClusterEvent) time.Time {
	for _, candidate := range []*time.Time{event.EventTime, event.LastTimestamp, event.FirstTimestamp} {
		if candidate != nil {
			return candidate.UTC()
		}
	}
	return time.Time{}
}

func workloadContainers(containers []corev1.Container) []model.ClusterWorkloadContainer {
	if len(containers) == 0 {
		return nil
	}
	out := make([]model.ClusterWorkloadContainer, 0, len(containers))
	for _, container := range containers {
		out = append(out, model.ClusterWorkloadContainer{
			Name:  strings.TrimSpace(container.Name),
			Image: strings.TrimSpace(container.Image),
		})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Name < out[j].Name
	})
	return out
}

func formatTolerations(tolerations []corev1.Toleration) []string {
	if len(tolerations) == 0 {
		return nil
	}
	out := make([]string, 0, len(tolerations))
	for _, toleration := range tolerations {
		parts := make([]string, 0, 4)
		if key := strings.TrimSpace(toleration.Key); key != "" {
			part := key
			if value := strings.TrimSpace(toleration.Value); value != "" {
				part += "=" + value
			}
			parts = append(parts, part)
		}
		if operator := strings.TrimSpace(string(toleration.Operator)); operator != "" {
			parts = append(parts, "op="+operator)
		}
		if effect := strings.TrimSpace(string(toleration.Effect)); effect != "" {
			parts = append(parts, "effect="+effect)
		}
		if toleration.TolerationSeconds != nil {
			parts = append(parts, "seconds="+strconv.FormatInt(int64(*toleration.TolerationSeconds), 10))
		}
		out = append(out, strings.Join(parts, " "))
	}
	sort.Strings(out)
	return out
}

func workloadCondition(kind, status, reason, message string) model.ClusterWorkloadCondition {
	return model.ClusterWorkloadCondition{
		Type:    kind,
		Status:  status,
		Reason:  strings.TrimSpace(reason),
		Message: strings.TrimSpace(message),
	}
}

func deploymentConditions(conditions []appsv1.DeploymentCondition) []model.ClusterWorkloadCondition {
	out := make([]model.ClusterWorkloadCondition, 0, len(conditions))
	for _, condition := range conditions {
		out = append(out, workloadCondition(string(condition.Type), string(condition.Status), condition.Reason, condition.Message))
	}
	return out
}

func daemonSetConditions(conditions []appsv1.DaemonSetCondition) []model.ClusterWorkloadCondition {
	out := make([]model.ClusterWorkloadCondition, 0, len(conditions))
	for _, condition := range conditions {
		out = append(out, workloadCondition(string(condition.Type), string(condition.Status), condition.Reason, condition.Message))
	}
	return out
}

func statefulSetConditions(conditions []appsv1.StatefulSetCondition) []model.ClusterWorkloadCondition {
	out := make([]model.ClusterWorkloadCondition, 0, len(conditions))
	for _, condition := range conditions {
		out = append(out, workloadCondition(string(condition.Type), string(condition.Status), condition.Reason, condition.Message))
	}
	return out
}

func podConditions(conditions []corev1.PodCondition) []model.ClusterWorkloadCondition {
	out := make([]model.ClusterWorkloadCondition, 0, len(conditions))
	for _, condition := range conditions {
		out = append(out, workloadCondition(string(condition.Type), string(condition.Status), condition.Reason, condition.Message))
	}
	return out
}

func rolloutStatusFromWorkload(workload model.ClusterWorkloadDetail) model.ClusterRolloutStatus {
	status := model.ClusterRolloutStatus{
		Kind:              workload.Kind,
		Namespace:         workload.Namespace,
		Name:              workload.Name,
		DesiredReplicas:   workload.DesiredReplicas,
		ReadyReplicas:     workload.ReadyReplicas,
		UpdatedReplicas:   workload.UpdatedReplicas,
		AvailableReplicas: workload.AvailableReplicas,
		Conditions:        append([]model.ClusterWorkloadCondition(nil), workload.Conditions...),
		ObservedAt:        time.Now().UTC(),
	}

	desired := derefInt32(workload.DesiredReplicas)
	ready := derefInt32(workload.ReadyReplicas)
	updated := derefInt32(workload.UpdatedReplicas)
	available := derefInt32(workload.AvailableReplicas)

	switch strings.ToLower(strings.TrimSpace(workload.Kind)) {
	case "pod":
		if len(workload.Pods) > 0 && workload.Pods[0].Ready {
			status.Status = "ready"
		} else if len(workload.Pods) > 0 {
			status.Status = strings.ToLower(strings.TrimSpace(workload.Pods[0].Phase))
		} else {
			status.Status = "unknown"
		}
	default:
		if desired > 0 && ready >= desired && updated >= desired && available >= desired {
			status.Status = "ready"
		} else if ready > 0 || updated > 0 || available > 0 {
			status.Status = "rolling"
		} else if desired == 0 {
			status.Status = "scaled-down"
		} else {
			status.Status = "degraded"
		}
	}

	if len(workload.Conditions) > 0 {
		parts := make([]string, 0, len(workload.Conditions))
		for _, condition := range workload.Conditions {
			if strings.TrimSpace(condition.Message) != "" {
				parts = append(parts, condition.Type+": "+strings.TrimSpace(condition.Message))
			}
		}
		status.Message = strings.Join(parts, " | ")
	}
	return status
}

func resolveClusterDNS(ctx context.Context, name, server, recordType string, timeout time.Duration) (model.ClusterDNSResolveResult, error) {
	name = strings.TrimSpace(name)
	recordType = strings.ToUpper(strings.TrimSpace(recordType))
	if name == "" {
		return model.ClusterDNSResolveResult{}, fmt.Errorf("name is required")
	}
	if timeout <= 0 {
		timeout = clusterProbeDefaultTimeout
	}
	if recordType == "" {
		recordType = "A"
	}
	if _, err := normalizeClusterDNSServer(server); err != nil {
		return model.ClusterDNSResolveResult{}, err
	}

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	resolver := clusterDNSResolver(server)
	result := model.ClusterDNSResolveResult{
		Name:       name,
		Server:     normalizeClusterDNSServerValue(server),
		RecordType: recordType,
		Answers:    []model.ClusterDNSAnswer{},
		ObservedAt: time.Now().UTC(),
	}

	appendAnswer := func(values ...string) {
		for _, value := range values {
			value = strings.TrimSpace(value)
			if value == "" {
				continue
			}
			result.Answers = append(result.Answers, model.ClusterDNSAnswer{Type: recordType, Value: value})
		}
	}

	switch recordType {
	case "A":
		values, err := resolver.LookupIP(ctx, "ip4", name)
		if err != nil {
			result.Error = err.Error()
		} else {
			for _, value := range values {
				appendAnswer(value.String())
			}
		}
	case "AAAA":
		values, err := resolver.LookupIP(ctx, "ip6", name)
		if err != nil {
			result.Error = err.Error()
		} else {
			for _, value := range values {
				appendAnswer(value.String())
			}
		}
	case "CNAME":
		value, err := resolver.LookupCNAME(ctx, name)
		if err != nil {
			result.Error = err.Error()
		} else {
			appendAnswer(value)
		}
	case "TXT":
		values, err := resolver.LookupTXT(ctx, name)
		if err != nil {
			result.Error = err.Error()
		} else {
			appendAnswer(values...)
		}
	case "MX":
		values, err := resolver.LookupMX(ctx, name)
		if err != nil {
			result.Error = err.Error()
		} else {
			for _, value := range values {
				appendAnswer(value.Host)
			}
		}
	case "NS":
		values, err := resolver.LookupNS(ctx, name)
		if err != nil {
			result.Error = err.Error()
		} else {
			for _, value := range values {
				appendAnswer(value.Host)
			}
		}
	default:
		return model.ClusterDNSResolveResult{}, fmt.Errorf("unsupported DNS record type %q", recordType)
	}

	sort.Slice(result.Answers, func(i, j int) bool {
		return result.Answers[i].Value < result.Answers[j].Value
	})
	return result, nil
}

func probeClusterNetwork(ctx context.Context, target string, timeout time.Duration) (model.ClusterNetworkConnectResult, error) {
	target = strings.TrimSpace(target)
	if target == "" {
		return model.ClusterNetworkConnectResult{}, fmt.Errorf("target is required")
	}
	host, _, err := net.SplitHostPort(target)
	if err != nil {
		return model.ClusterNetworkConnectResult{}, fmt.Errorf("target must be host:port: %w", err)
	}
	if timeout <= 0 {
		timeout = clusterProbeDefaultTimeout
	}

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	result := model.ClusterNetworkConnectResult{
		Target:     target,
		Network:    "tcp",
		ObservedAt: time.Now().UTC(),
	}

	resolved, lookupErr := net.DefaultResolver.LookupIPAddr(ctx, host)
	if lookupErr == nil {
		result.ResolvedAddresses = make([]string, 0, len(resolved))
		for _, address := range resolved {
			result.ResolvedAddresses = append(result.ResolvedAddresses, address.IP.String())
		}
		sort.Strings(result.ResolvedAddresses)
	}

	dialer := net.Dialer{Timeout: timeout}
	startedAt := time.Now()
	conn, err := dialer.DialContext(ctx, "tcp", target)
	result.DurationMillis = time.Since(startedAt).Milliseconds()
	if err != nil {
		result.Error = err.Error()
		return result, nil
	}
	defer conn.Close()

	result.Success = true
	result.RemoteAddr = conn.RemoteAddr().String()
	return result, nil
}

func probeClusterTLS(ctx context.Context, target, serverName string, timeout time.Duration) (model.ClusterTLSProbeResult, error) {
	target = strings.TrimSpace(target)
	serverName = strings.TrimSpace(serverName)
	if target == "" {
		return model.ClusterTLSProbeResult{}, fmt.Errorf("target is required")
	}
	host, _, err := net.SplitHostPort(target)
	if err != nil {
		return model.ClusterTLSProbeResult{}, fmt.Errorf("target must be host:port: %w", err)
	}
	if timeout <= 0 {
		timeout = clusterProbeDefaultTimeout
	}
	if serverName == "" && net.ParseIP(host) == nil {
		serverName = host
	}

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	result := model.ClusterTLSProbeResult{
		Target:     target,
		ServerName: serverName,
		ObservedAt: time.Now().UTC(),
	}

	dialer := &net.Dialer{Timeout: timeout}
	startedAt := time.Now()
	conn, err := tls.DialWithDialer(dialer, "tcp", target, &tls.Config{
		ServerName:         serverName,
		InsecureSkipVerify: true,
	})
	result.DurationMillis = time.Since(startedAt).Milliseconds()
	if err != nil {
		result.Error = err.Error()
		return result, nil
	}
	defer conn.Close()

	state := conn.ConnectionState()
	result.Success = true
	result.Version = tlsVersionString(state.Version)
	result.CipherSuite = tls.CipherSuiteName(state.CipherSuite)
	result.NegotiatedProtocol = strings.TrimSpace(state.NegotiatedProtocol)
	result.PeerCertificates = clusterPeerCertificates(state.PeerCertificates)

	if serverName != "" && len(state.PeerCertificates) > 0 {
		pool, _ := x509.SystemCertPool()
		options := x509.VerifyOptions{
			DNSName:       serverName,
			Roots:         pool,
			Intermediates: x509.NewCertPool(),
		}
		for _, certificate := range state.PeerCertificates[1:] {
			options.Intermediates.AddCert(certificate)
		}
		if _, err := state.PeerCertificates[0].Verify(options); err != nil {
			result.VerificationError = err.Error()
		} else {
			result.Verified = true
		}
	}

	return result, nil
}

func (s *Server) probeClusterWebSocketAttempt(ctx context.Context, target, rawURL string, headers map[string]string, timeout time.Duration) model.ClusterWebSocketProbeAttempt {
	attempt := model.ClusterWebSocketProbeAttempt{
		Target: target,
		URL:    rawURL,
	}
	if timeout <= 0 {
		timeout = clusterProbeDefaultTimeout
	}
	client := s.newClusterProbeHTTPClient(timeout)
	requestCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	httpReq, err := http.NewRequestWithContext(requestCtx, http.MethodGet, rawURL, nil)
	if err != nil {
		attempt.Error = fmt.Sprintf("build websocket request: %v", err)
		return attempt
	}
	for key, value := range headers {
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		httpReq.Header.Set(key, value)
	}
	httpReq.Header.Set("Connection", "Upgrade")
	httpReq.Header.Set("Upgrade", "websocket")
	httpReq.Header.Set("Sec-WebSocket-Version", "13")
	httpReq.Header.Set("Sec-WebSocket-Key", clusterWebSocketSampleKey)
	if strings.TrimSpace(httpReq.Header.Get("Accept")) == "" {
		httpReq.Header.Set("Accept", "*/*")
	}

	startedAt := time.Now()
	resp, err := client.Do(httpReq)
	attempt.DurationMillis = time.Since(startedAt).Milliseconds()
	if err != nil {
		attempt.Error = err.Error()
		return attempt
	}
	defer resp.Body.Close()

	attempt.Status = resp.Status
	attempt.StatusCode = resp.StatusCode
	attempt.Headers = clusterWebSocketHeaders(resp.Header)
	attempt.Upgraded = clusterWebSocketHandshakeSucceeded(resp)
	if !attempt.Upgraded {
		attempt.BodyPreview = readClusterWebSocketBodyPreview(resp.Body, clusterWebSocketBodyBytes)
	}
	return attempt
}

func (s *Server) newClusterProbeHTTPClient(timeout time.Duration) *http.Client {
	baseClient := s.appRequestHTTPClient
	if baseClient == nil {
		baseClient = newAppDiagnosticHTTPClient()
	}

	transport := http.DefaultTransport.(*http.Transport).Clone()
	if current, ok := baseClient.Transport.(*http.Transport); ok && current != nil {
		transport = current.Clone()
	}
	transport.ForceAttemptHTTP2 = false
	transport.ResponseHeaderTimeout = timeout
	transport.TLSHandshakeTimeout = timeout

	return &http.Client{
		Transport: transport,
		Jar:       baseClient.Jar,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func normalizeClusterWebSocketPath(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "/", nil
	}
	if strings.HasPrefix(raw, "http://") || strings.HasPrefix(raw, "https://") || strings.HasPrefix(raw, "ws://") || strings.HasPrefix(raw, "wss://") {
		return "", fmt.Errorf("path must be relative to the app service or public route")
	}
	if strings.HasPrefix(raw, "?") {
		return "/" + raw, nil
	}
	if strings.HasPrefix(raw, "/") {
		return raw, nil
	}
	return "/" + raw, nil
}

func buildClusterWebSocketURL(baseURL, requestPath string) (string, error) {
	base, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil {
		return "", fmt.Errorf("parse base URL: %w", err)
	}
	relative, err := url.Parse(requestPath)
	if err != nil {
		return "", fmt.Errorf("parse request path: %w", err)
	}
	base.Path = joinClusterWebSocketPath(base.Path, relative.Path)
	base.RawPath = ""
	base.RawQuery = relative.RawQuery
	base.Fragment = ""
	return base.String(), nil
}

func joinClusterWebSocketPath(basePath, requestPath string) string {
	basePath = strings.TrimSpace(basePath)
	requestPath = strings.TrimSpace(requestPath)
	switch {
	case requestPath == "":
		if basePath == "" {
			return "/"
		}
		return basePath
	case strings.HasPrefix(requestPath, "/"):
		return requestPath
	case basePath == "" || basePath == "/":
		return "/" + requestPath
	default:
		return strings.TrimRight(basePath, "/") + "/" + requestPath
	}
}

func clusterWebSocketPublicBaseURL(app model.App) string {
	if app.Route == nil {
		return ""
	}
	if value := strings.TrimSpace(app.Route.PublicURL); value != "" {
		return value
	}
	if value := strings.TrimSpace(app.Route.Hostname); value != "" {
		return "https://" + value
	}
	return ""
}

func clusterWebSocketHeaders(header http.Header) map[string]string {
	if len(header) == 0 {
		return nil
	}
	values := make(map[string]string, len(header))
	for key, entries := range header {
		key = strings.TrimSpace(key)
		if key == "" || len(entries) == 0 {
			continue
		}
		values[key] = strings.Join(entries, ", ")
	}
	if len(values) == 0 {
		return nil
	}
	return values
}

func clusterWebSocketHandshakeSucceeded(resp *http.Response) bool {
	if resp == nil || resp.StatusCode != http.StatusSwitchingProtocols {
		return false
	}
	if !clusterHeaderContainsToken(resp.Header.Get("Connection"), "upgrade") {
		return false
	}
	if !clusterHeaderContainsToken(resp.Header.Get("Upgrade"), "websocket") {
		return false
	}
	return strings.TrimSpace(resp.Header.Get("Sec-WebSocket-Accept")) == clusterWebSocketSampleAck
}

func clusterHeaderContainsToken(raw, token string) bool {
	token = strings.ToLower(strings.TrimSpace(token))
	if token == "" {
		return false
	}
	for _, part := range strings.Split(strings.ToLower(raw), ",") {
		if strings.TrimSpace(part) == token {
			return true
		}
	}
	return false
}

func readClusterWebSocketBodyPreview(body io.Reader, maxBytes int) string {
	if body == nil {
		return ""
	}
	if maxBytes <= 0 {
		maxBytes = clusterWebSocketBodyBytes
	}
	payload, err := io.ReadAll(io.LimitReader(body, int64(maxBytes+1)))
	if err != nil {
		return fmt.Sprintf("read response body: %v", err)
	}
	truncated := len(payload) > maxBytes
	if truncated {
		payload = payload[:maxBytes]
	}
	preview := strings.TrimSpace(string(payload))
	if truncated {
		preview += "..."
	}
	return preview
}

func explainClusterWebSocketProbe(result model.ClusterWebSocketProbeResult) (string, string) {
	switch {
	case !result.RouteConfigured && result.Service.Upgraded:
		return "public_route_missing_service_ok", "The app service accepted the WebSocket upgrade directly, but the app does not have a public route configured."
	case !result.RouteConfigured:
		return "public_route_missing", "The app does not have a public route configured. Only the direct service probe could be evaluated."
	case result.Service.Upgraded && result.PublicRoute.Upgraded:
		return "service_and_public_route_ok", "WebSocket handshakes upgraded both directly against the app service and through the public route."
	case result.Service.Upgraded && result.PublicRoute.StatusCode == http.StatusBadGateway:
		return "public_route_502_service_ok", "WebSocket handshake succeeded directly against the app service, but the public route returned 502. The proxy layer is failing before the request reaches the app."
	case result.Service.Upgraded && strings.TrimSpace(result.PublicRoute.Error) != "":
		return "public_route_error_service_ok", "WebSocket handshake succeeded directly against the app service, but the public-route probe failed before it could upgrade. The route or edge path is the likely fault domain."
	case result.Service.Upgraded && !result.PublicRoute.Upgraded:
		return "public_route_rejected_service_ok", "The app service accepted the WebSocket upgrade directly, but the public route did not return 101. Compare the public-route status and headers to isolate the proxy behavior."
	case !result.Service.Upgraded && result.PublicRoute.Upgraded:
		return "service_probe_failed_public_route_ok", "The public route upgraded successfully even though the direct service probe did not. The app may require route-specific headers or middleware."
	default:
		return "service_rejected", "The direct app-service probe did not upgrade, so the failure is not isolated to the public proxy path. Inspect the service response and app endpoint behavior first."
	}
}

func clusterPeerCertificates(certificates []*x509.Certificate) []model.ClusterTLSPeerCertificate {
	if len(certificates) == 0 {
		return nil
	}
	out := make([]model.ClusterTLSPeerCertificate, 0, len(certificates))
	for _, certificate := range certificates {
		if certificate == nil {
			continue
		}
		out = append(out, model.ClusterTLSPeerCertificate{
			Subject:     certificate.Subject.String(),
			Issuer:      certificate.Issuer.String(),
			SHA256:      sha256Fingerprint(certificate.Raw),
			DNSNames:    append([]string(nil), certificate.DNSNames...),
			IPAddresses: ipStrings(certificate.IPAddresses),
			NotBefore:   certificate.NotBefore.UTC(),
			NotAfter:    certificate.NotAfter.UTC(),
		})
	}
	return out
}

func sha256Fingerprint(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func tlsVersionString(version uint16) string {
	switch version {
	case tls.VersionTLS10:
		return "TLS1.0"
	case tls.VersionTLS11:
		return "TLS1.1"
	case tls.VersionTLS12:
		return "TLS1.2"
	case tls.VersionTLS13:
		return "TLS1.3"
	default:
		return fmt.Sprintf("0x%x", version)
	}
}

func clusterDNSResolver(server string) *net.Resolver {
	target := normalizeClusterDNSServerValue(server)
	if target == "" {
		return net.DefaultResolver
	}

	return &net.Resolver{
		PreferGo: true,
		Dial: func(ctx context.Context, network, _ string) (net.Conn, error) {
			dialer := net.Dialer{}
			return dialer.DialContext(ctx, network, target)
		},
	}
}

func normalizeClusterDNSServer(raw string) (string, error) {
	value := normalizeClusterDNSServerValue(raw)
	if value == "" {
		return "", nil
	}
	host, port, err := net.SplitHostPort(value)
	if err != nil {
		return "", fmt.Errorf("server must be an IP address or host[:port]")
	}
	if strings.TrimSpace(host) == "" || strings.TrimSpace(port) == "" {
		return "", fmt.Errorf("server must be an IP address or host[:port]")
	}
	return value, nil
}

func normalizeClusterDNSServerValue(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if _, _, err := net.SplitHostPort(raw); err == nil {
		return raw
	}
	return net.JoinHostPort(raw, "53")
}

func runClusterExecWithRetries(
	ctx context.Context,
	runner filesystemPodExecRunner,
	namespace string,
	podName string,
	containerName string,
	command []string,
	retries int,
	retryDelay time.Duration,
	attemptTimeout time.Duration,
) ([]byte, int, error) {
	if retries < 0 {
		retries = 0
	}
	if retryDelay <= 0 {
		retryDelay = 250 * time.Millisecond
	}
	attempts := 0
	for {
		attempts++
		attemptCtx := ctx
		cancelAttempt := func() {}
		if attemptTimeout > 0 {
			attemptCtx, cancelAttempt = context.WithTimeout(ctx, attemptTimeout)
		}
		output, err := runner.Run(attemptCtx, namespace, podName, containerName, nil, command...)
		cancelAttempt()
		if err == nil {
			return output, attempts, nil
		}
		if ctx.Err() != nil {
			return nil, attempts, ctx.Err()
		}
		if attempts >= retries+1 || !isRetryableClusterExecError(err) {
			return nil, attempts, err
		}
		select {
		case <-ctx.Done():
			return nil, attempts, ctx.Err()
		case <-time.After(retryDelay):
		}
	}
}

func isRetryableClusterExecError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	text := strings.ToLower(strings.TrimSpace(err.Error()))
	for _, marker := range []string{
		"unexpected eof",
		"eof",
		"connection reset by peer",
		"client connection lost",
		"stream error",
		"websocket: close 1006",
	} {
		if strings.Contains(text, marker) {
			return true
		}
	}
	return false
}

func manifestMap(value any) (map[string]any, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("marshal workload manifest: %w", err)
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("decode workload manifest: %w", err)
	}
	return out, nil
}

func readIntQuery(r *http.Request, key string, defaultValue int) (int, error) {
	raw := strings.TrimSpace(r.URL.Query().Get(key))
	if raw == "" {
		return defaultValue, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return defaultValue, fmt.Errorf("%s must be an integer", key)
	}
	return value, nil
}

func readDurationMillisQuery(r *http.Request, key string, defaultValue time.Duration) (time.Duration, error) {
	value, err := readIntQuery(r, key, int(defaultValue/time.Millisecond))
	if err != nil {
		return defaultValue, err
	}
	if value <= 0 {
		return defaultValue, nil
	}
	return time.Duration(value) * time.Millisecond, nil
}

func trimStringSlice(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	out := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		out = append(out, value)
	}
	return out
}

func cloneOptionalTime(value *metav1.Time) *time.Time {
	if value == nil || value.IsZero() {
		return nil
	}
	copy := value.UTC()
	return &copy
}

func nonZeroTime(value time.Time) *time.Time {
	if value.IsZero() {
		return nil
	}
	copy := value.UTC()
	return &copy
}

func int32Ptr(value int32) *int32 {
	copy := value
	return &copy
}

func derefInt32(value *int32) int32 {
	if value == nil {
		return 0
	}
	return *value
}

func ipStrings(values []net.IP) []string {
	if len(values) == 0 {
		return nil
	}
	out := make([]string, 0, len(values))
	for _, value := range values {
		out = append(out, value.String())
	}
	sort.Strings(out)
	return out
}

func firstNonEmptyString(values ...string) string {
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value != "" {
			return value
		}
	}
	return ""
}
