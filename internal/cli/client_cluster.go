package cli

import (
	"net/url"
	"strconv"
	"strings"
	"time"

	"fugue/internal/model"
)

type clusterPodsOptions struct {
	Namespace         string
	Node              string
	LabelSelector     string
	IncludeTerminated bool
}

type clusterEventsOptions struct {
	Namespace string
	Kind      string
	Name      string
	Type      string
	Reason    string
	Limit     int
}

type clusterLogsOptions struct {
	Namespace string
	Pod       string
	Container string
	TailLines int
	Previous  bool
}

type clusterLogsResponse struct {
	Namespace string `json:"namespace"`
	Pod       string `json:"pod"`
	Container string `json:"container,omitempty"`
	Logs      string `json:"logs"`
}

type clusterExecRequest struct {
	Namespace    string        `json:"namespace"`
	Pod          string        `json:"pod"`
	Container    string        `json:"container,omitempty"`
	Command      []string      `json:"command"`
	Retries      int           `json:"retries,omitempty"`
	RetryDelay   time.Duration `json:"-"`
	Timeout      time.Duration `json:"-"`
	RetryDelayMS int           `json:"retry_delay_ms,omitempty"`
	TimeoutMS    int           `json:"timeout_ms,omitempty"`
}

type clusterExecResponse struct {
	Namespace    string   `json:"namespace"`
	Pod          string   `json:"pod"`
	Container    string   `json:"container,omitempty"`
	Command      []string `json:"command"`
	Output       string   `json:"output"`
	AttemptCount int      `json:"attempt_count,omitempty"`
}

const clusterExecHTTPTimeoutPadding = 15 * time.Second

type clusterWebSocketProbeRequest struct {
	AppID     string            `json:"app_id"`
	Path      string            `json:"path,omitempty"`
	Headers   map[string]string `json:"headers,omitempty"`
	TimeoutMS int               `json:"timeout_ms,omitempty"`
}

func (c *Client) ListClusterPods(opts clusterPodsOptions) ([]model.ClusterPod, error) {
	query := queryValues("namespace", opts.Namespace, "node", opts.Node, "label_selector", opts.LabelSelector)
	setBoolTrueQuery(query, "include_terminated", opts.IncludeTerminated)
	return doOpenAPIQuery[[]model.ClusterPod](c, opListClusterPods, query, nil)
}

func (c *Client) ListClusterEvents(opts clusterEventsOptions) ([]model.ClusterEvent, error) {
	query := queryValues("namespace", opts.Namespace, "kind", opts.Kind, "name", opts.Name, "type", opts.Type, "reason", opts.Reason)
	setPositiveIntQuery(query, "limit", opts.Limit)
	return doOpenAPIQuery[[]model.ClusterEvent](c, opListClusterEvents, query, nil)
}

func (c *Client) GetClusterLogs(opts clusterLogsOptions) (clusterLogsResponse, error) {
	query := queryValues("namespace", opts.Namespace, "pod", opts.Pod, "container", opts.Container)
	setPositiveIntQuery(query, "tail_lines", opts.TailLines)
	setBoolTrueQuery(query, "previous", opts.Previous)
	return doOpenAPIQuery[clusterLogsResponse](c, opGetClusterLogs, query, nil)
}

func (c *Client) ExecClusterPod(req clusterExecRequest) (clusterExecResponse, error) {
	if req.RetryDelayMS == 0 && req.RetryDelay > 0 {
		req.RetryDelayMS = int(req.RetryDelay.Milliseconds())
	}
	if req.TimeoutMS == 0 && req.Timeout > 0 {
		req.TimeoutMS = int(req.Timeout.Milliseconds())
	}
	return doOpenAPIQueryWithTimeout[clusterExecResponse](c, opExecClusterPod, nil, req, clusterExecControlPlaneRequestTimeout(req))
}

func clusterExecControlPlaneRequestTimeout(req clusterExecRequest) time.Duration {
	attemptTimeout := req.Timeout
	if attemptTimeout <= 0 && req.TimeoutMS > 0 {
		attemptTimeout = time.Duration(req.TimeoutMS) * time.Millisecond
	}
	if attemptTimeout <= 0 {
		attemptTimeout = 60 * time.Second
	}

	retries := req.Retries
	if retries < 0 {
		retries = 0
	}

	retryDelay := req.RetryDelay
	if retryDelay <= 0 && req.RetryDelayMS > 0 {
		retryDelay = time.Duration(req.RetryDelayMS) * time.Millisecond
	}
	if retryDelay <= 0 {
		retryDelay = 250 * time.Millisecond
	}

	maxDuration := time.Duration(1<<63 - 1)
	attempts := retries + 1
	if attempts <= 0 || attemptTimeout > maxDuration/time.Duration(attempts) {
		return 0
	}
	timeout := attemptTimeout * time.Duration(attempts)
	if timeout > maxDuration-clusterExecHTTPTimeoutPadding {
		return 0
	}
	timeout += clusterExecHTTPTimeoutPadding
	if retries > 0 {
		if retryDelay > (maxDuration-timeout)/time.Duration(retries) {
			return 0
		}
		timeout += retryDelay * time.Duration(retries)
	}
	return timeout
}

func (c *Client) ResolveClusterDNS(name, server, recordType string) (model.ClusterDNSResolveResult, error) {
	query := url.Values{"name": {strings.TrimSpace(name)}}
	if value := strings.TrimSpace(server); value != "" {
		query.Set("server", value)
	}
	if value := strings.TrimSpace(recordType); value != "" {
		query.Set("type", value)
	}
	return doOpenAPIQuery[model.ClusterDNSResolveResult](c, opResolveClusterDNS, query, nil)
}

func (c *Client) ConnectClusterNetwork(target string, timeout time.Duration) (model.ClusterNetworkConnectResult, error) {
	query := url.Values{"target": {strings.TrimSpace(target)}}
	if timeout > 0 {
		query.Set("timeout_ms", strconv.FormatInt(timeout.Milliseconds(), 10))
	}
	return doOpenAPIQuery[model.ClusterNetworkConnectResult](c, opConnectClusterNetwork, query, nil)
}

func (c *Client) ProbeClusterWebSocket(req clusterWebSocketProbeRequest, timeout time.Duration) (model.ClusterWebSocketProbeResult, error) {
	if req.TimeoutMS == 0 && timeout > 0 {
		req.TimeoutMS = int(timeout.Milliseconds())
	}
	return doOpenAPI[model.ClusterWebSocketProbeResult](c, opProbeClusterWebSocket, req)
}

func (c *Client) ProbeClusterTLS(target, serverName string, timeout time.Duration) (model.ClusterTLSProbeResult, error) {
	query := url.Values{"target": {strings.TrimSpace(target)}}
	if value := strings.TrimSpace(serverName); value != "" {
		query.Set("server_name", value)
	}
	if timeout > 0 {
		query.Set("timeout_ms", strconv.FormatInt(timeout.Milliseconds(), 10))
	}
	return doOpenAPIQuery[model.ClusterTLSProbeResult](c, opProbeClusterTLS, query, nil)
}

func (c *Client) GetClusterWorkload(namespace, kind, name string) (model.ClusterWorkloadDetail, error) {
	return doOpenAPI[model.ClusterWorkloadDetail](c, opGetClusterWorkload, nil, namespace, kind, name)
}

func (c *Client) GetClusterService(namespace, name string) (model.ClusterServiceDetail, error) {
	return doOpenAPI[model.ClusterServiceDetail](c, opGetClusterService, nil, namespace, name)
}

func (c *Client) GetClusterRolloutStatus(namespace, kind, name string) (model.ClusterRolloutStatus, error) {
	return doOpenAPI[model.ClusterRolloutStatus](c, opGetClusterRolloutStatus, nil, namespace, kind, name)
}
