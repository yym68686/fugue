package edge

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/tcpdiag"
)

var edgeStructuredLogMu sync.Mutex
var edgeProxyRequestSequence uint64

func (s *Service) logProxyObservationFact(observed edgeProxyObservation) {
	if s == nil || s.Logger == nil || observed.InternalWarmup {
		return
	}
	lkgGeneration := ""
	s.mu.Lock()
	lkgGeneration = strings.TrimSpace(s.snapshot.LKGGeneration)
	s.mu.Unlock()
	writeEdgeStructuredLog(s.Logger.Writer(), edgeProxyObservationRequestFactFields(observed, s.Config, lkgGeneration))
	if s.gateway != nil && s.gateway.factsOut != nil {
		s.gateway.factsOut.offer(observed)
	}
}

func writeEdgeStructuredLog(w io.Writer, fields map[string]any) bool {
	if w == nil || len(fields) == 0 {
		return false
	}
	body, err := json.Marshal(fields)
	if err != nil {
		return false
	}
	body = append(body, '\n')
	edgeStructuredLogMu.Lock()
	defer edgeStructuredLogMu.Unlock()
	n, err := w.Write(body)
	return err == nil && n == len(body)
}

func edgeProxyObservationRequestFactFields(observed edgeProxyObservation, cfg config.EdgeConfig, lkgGeneration string) map[string]any {
	if observed.StatusCode == 0 {
		observed.StatusCode = http.StatusOK
	}
	if observed.TTFB <= 0 {
		observed.TTFB = observed.Duration
	}
	if observed.Upstream <= 0 && observed.Proxied {
		observed.Upstream = observed.Duration
	}
	route := observed.Route
	correlationKey := model.EdgeRouteDecisionCorrelationKey(route.DecisionID, observed.BundleVersion, route.RouteGeneration)
	platformErrorClass := edgePlatformErrorClass(observed)
	if model.PlatformErrorClassRequiresDecision(platformErrorClass) && correlationKey == "" {
		platformErrorClass = model.PlatformErrorClassDecisionMissing
	}
	summary := map[string]any{
		"request_source":          edgeRequestSourceForObservation(observed),
		"health_probe":            observed.HealthProbe,
		"health_probe_id":         strings.TrimSpace(observed.HealthProbeID),
		"health_probe_source":     strings.TrimSpace(observed.HealthProbeSource),
		"health_probe_target_ip":  strings.TrimSpace(observed.HealthProbeTargetIP),
		"health_probe_user_agent": strings.TrimSpace(observed.HealthProbeUserAgent),
		"cache_warmup_id":         strings.TrimSpace(observed.CacheWarmupID),
		"route_kind":              strings.TrimSpace(route.RouteKind),
		"route_generation":        strings.TrimSpace(route.RouteGeneration),
		"decision_id":             strings.TrimSpace(route.DecisionID),
		"bundle_version":          strings.TrimSpace(observed.BundleVersion),
		"status_reason":           strings.TrimSpace(route.StatusReason),
		"correlation_key":         correlationKey,
		"status_class":            edgeStatusClass(observed.StatusCode),
		"platform_error_class":    platformErrorClass,
		"origin_connected":        observed.OriginGotConn,
		"slot":                    strings.TrimSpace(cfg.EdgeSlot),
		"release_epoch":           strings.TrimSpace(cfg.EdgeReleaseEpoch),
		"lkg_generation":          strings.TrimSpace(lkgGeneration),
		"origin_resolution_mode":  edgeOriginResolutionMode(route),
		"deployment_generation":   strings.TrimSpace(route.DeploymentGeneration),
		"release_id":              strings.TrimSpace(observed.ReleaseID),
		"release_role":            strings.TrimSpace(observed.ReleaseRole),
		"traffic_weight":          observed.TrafficWeight,
		"edge_request_id":         strings.TrimSpace(observed.EdgeRequestID),
		"protocol":                strings.TrimSpace(observed.Protocol),
		"proxy_protocol":          observed.ProxyProtocol,
		"dispatch_wait_ms":        durationMilliseconds(observed.DispatchWait),
		"before_origin_ms":        durationMilliseconds(observed.BeforeOrigin),
		"origin_acquire_ms":       durationMilliseconds(observed.OriginAcquire),
		"edge_capacity_rejected":  observed.FlowRejected,
		"response_write_ms":       durationMilliseconds(observed.ResponseWrite),
		"max_response_write_ms":   durationMilliseconds(observed.MaxResponseWrite),
		"slow_writes":             observed.SlowWrites,
		"client_ip":               strings.TrimSpace(observed.ClientIP),
		"client_remote_addr":      strings.TrimSpace(observed.ClientRemoteAddr),
		"edge_group_id":           firstNonEmpty(route.EdgeGroupID, cfg.EdgeGroupID),
		"runtime_edge_group_id":   firstNonEmpty(route.RuntimeEdgeGroupID, route.RuntimeEdgeGroup),
		"runtime_region":          edgeGroupRegion(firstNonEmpty(route.RuntimeEdgeGroupID, route.RuntimeEdgeGroup)),
		"fallback_hit":            observed.FallbackHit,
		"peer_fallback":           observed.PeerFallback,
		"websocket":               observed.WebSocket,
		"sse":                     observed.SSE,
		"upload":                  observed.Upload,
		"cache_status":            firstNonEmpty(strings.TrimSpace(observed.CacheStatus), edgeCacheStatusBypass),
		"cache_policy_id":         strings.TrimSpace(observed.CachePolicyID),
		"asset_class":             strings.TrimSpace(observed.AssetClass),
		"path":                    strings.TrimSpace(observed.Path),
		"origin_got_conn":         observed.OriginGotConn,
		"origin_conn_reused":      observed.OriginConnectionReused,
		"origin_conn_was_idle":    observed.OriginConnectionWasIdle,
		"origin_conn_idle_ms":     observed.OriginConnectionIdle.Milliseconds(),
		"origin_wrote_headers":    observed.OriginWroteHeaders,
		"origin_wrote_request":    observed.OriginWroteRequest,
		"origin_first_byte":       observed.OriginTTFB > 0,
		"request_body_eof":        observed.RequestBodyEOF,
	}
	if !observed.HostCompletedAt.IsZero() {
		summary["host_completed_at"] = observed.HostCompletedAt.UTC().Format(time.RFC3339Nano)
	}
	if observed.RelayMode != "" || observed.RelayReason != "" {
		relay := map[string]any{
			"mode": observed.RelayMode, "reason": observed.RelayReason, "peer": observed.RelayPeer,
			"origin_health": observed.RelayLocalState, "dispatch_id": observed.RelayDispatchID,
			"dispatched": observed.RelayDispatched, "prepare_ms": observed.RelayPrepare.Milliseconds(),
			"peer_connect_ms": observed.RelayConnect.Milliseconds(), "peer_write_ms": observed.RelayWrite.Milliseconds(),
			"peer_ttfb_ms": observed.RelayTTFB.Milliseconds(), "peer_error": observed.RelayError,
		}
		if observed.RelayEvidence != nil {
			relay["evidence"] = observed.RelayEvidence.logFields()
		}
		summary["origin_relay"] = relay
	}
	if observed.Rejection != nil {
		summary["edge_capacity"] = observed.Rejection
	}
	if observed.OriginTransportErrorKind != "" {
		summary["origin_transport_error_kind"] = observed.OriginTransportErrorKind
	}
	if observed.ServiceOutcome != "" {
		summary["service_outcome"] = observed.ServiceOutcome
	}
	if observed.OriginResolutionMode != "" {
		summary["origin_resolution_mode"] = observed.OriginResolutionMode
	}
	if observed.PeerFallback {
		summary["origin_resolution_mode"] = "peer_https"
		summary["origin_attempts"] = observed.originAttempts
	}
	if observed.PeerFallbackSkip != "" {
		summary["peer_fallback_skip"] = observed.PeerFallbackSkip
	}
	if observed.OriginTLSProtocol != "" {
		summary["origin_tls_protocol"] = observed.OriginTLSProtocol
	}
	if observed.OriginTLSErrorKind != "" {
		summary["origin_tls_error_kind"] = observed.OriginTLSErrorKind
	}
	if observed.RequestBytes > 0 || observed.RequestBodyReadBytes > 0 {
		summary["request_body_read_bytes"] = nonNegativeInt64(observed.RequestBodyReadBytes)
	}
	if observed.RequestBytes > 0 {
		summary["request_content_length"] = observed.RequestBytes
		if observed.RequestBodyReadBytes < observed.RequestBytes {
			summary["request_body_complete"] = false
			summary["request_body_missing_bytes"] = observed.RequestBytes - observed.RequestBodyReadBytes
			if observed.RequestBodyBuffered {
				summary["final_read_wait_ms"] = durationMilliseconds(observed.FinalReadWait)
			}
		} else {
			summary["request_body_complete"] = true
		}
	}
	if errText := logSafeValue(observed.RequestBodyReadError); errText != "-" {
		summary["request_body_read_error"] = errText
	}
	if observed.RequestBodyBufferAttempted {
		summary["request_body_buffer_attempted"] = true
		summary["request_body_buffer_stream_fallback"] = observed.RequestBodyStreamFallback
		summary["request_body_buffer_reason"] = observed.RequestBodyBufferReason
		summary["request_body_limit_bytes"] = observed.RequestBodyLimit
		summary["request_body_buffer_budget_bytes"] = observed.RequestBodyBufferBudget
		summary["request_body_buffer_used_bytes"] = observed.RequestBodyBufferUsed
		summary["request_body_buffer_active_requests"] = observed.RequestBodyBufferActive
		if observed.RequestBodyBudgetSnapshot != nil {
			summary["request_body_buffer_budget_snapshot"] = observed.RequestBodyBudgetSnapshot
		}
	}
	if observed.RequestBodyBuffered {
		summary["request_body_buffered"] = true
		summary["request_body_buffer_bytes"] = nonNegativeInt64(observed.RequestBodyBufferBytes)
		summary["request_body_buffer_ms"] = durationMilliseconds(observed.RequestBodyBuffer)
		summary["request_body_buffer_budget_bytes"] = nonNegativeInt64(observed.RequestBodyBufferBudget)
		summary["request_body_buffer_used_bytes"] = nonNegativeInt64(observed.RequestBodyBufferUsed)
		summary["request_body_buffer_active_requests"] = nonNegativeInt64(observed.RequestBodyBufferActive)
		summary["file_write_ms"] = durationMilliseconds(observed.FileWrite)
		summary["avg_bps"] = nonNegativeInt64(observed.AvgBPS)
		summary["min_window_bps"] = nonNegativeInt64(observed.MinWindowBPS)
		for key, value := range tcpdiag.SnapshotFields("edge_proxy", observed.EdgeProxyTCPInfo) {
			summary[key] = value
		}
	}
	if observed.RequestBodyBuffered || observed.RequestBodyReadBytes > 0 || observed.RequestBodyReadError != "" {
		summary["body_read_block_ms"] = durationMilliseconds(observed.BodyReadBlock)
		summary["first_body_byte_ms"] = durationMilliseconds(observed.FirstBodyByte)
		summary["last_body_byte_ms"] = durationMilliseconds(observed.LastBodyByte)
		summary["max_read_gap_ms"] = durationMilliseconds(observed.MaxReadGap)
		summary["read_calls"] = nonNegativeInt64(observed.ReadCalls)
	}
	if errText := logSafeValue(observed.RequestBodyBufferError); errText != "-" {
		summary["request_body_buffer_error"] = errText
	}
	if observed.OriginDNS > 0 {
		summary["origin_dns_ms"] = durationMilliseconds(observed.OriginDNS)
	}
	if errText := logSafeValue(observed.OriginDNSError); errText != "-" {
		summary["origin_dns_error"] = errText
	}
	if observed.OriginConnect > 0 {
		summary["origin_connect_ms"] = durationMilliseconds(observed.OriginConnect)
	}
	if errText := logSafeValue(observed.OriginConnectError); errText != "-" {
		summary["origin_connect_error"] = errText
	}
	if addr := logSafeValue(observed.OriginRemoteAddr); addr != "-" {
		summary["origin_remote_addr"] = addr
	}
	if addr := logSafeValue(observed.OriginLocalAddr); addr != "-" {
		summary["origin_local_addr"] = addr
	}
	if observed.OriginRequestWrite > 0 {
		summary["origin_request_write_ms"] = durationMilliseconds(observed.OriginRequestWrite)
	}
	if errText := logSafeValue(errString(observed.OriginRequestWriteErr)); errText != "-" {
		summary["origin_request_write_error"] = errText
	}
	if wait := originResponseHeaderWait(observed); wait > 0 {
		summary["origin_response_wait_ms"] = durationMilliseconds(wait)
	}
	if observed.OriginTTFB > 0 {
		summary["origin_ttfb_ms"] = durationMilliseconds(observed.OriginTTFB)
	}
	if observed.OriginTotal > 0 {
		summary["origin_total_ms"] = durationMilliseconds(observed.OriginTotal)
	}
	if observed.OriginResponseBodyErrorKind != "" {
		summary["origin_response_body_error_kind"] = observed.OriginResponseBodyErrorKind
	}
	if observed.ResponseWriteErrorKind != "" {
		summary["response_write_error_kind"] = observed.ResponseWriteErrorKind
	}
	if observed.ClientCanceled {
		summary["client_canceled"] = true
	} else if strings.TrimSpace(observed.UpstreamError) != "" {
		summary["upstream_error"] = true
	}
	summaryJSON, _ := json.Marshal(summary)
	return map[string]any{
		"event_type":           "request_fact",
		"message":              "edge request",
		"tenant_id":            strings.TrimSpace(route.TenantID),
		"app_id":               strings.TrimSpace(route.AppID),
		"release_id":           strings.TrimSpace(observed.ReleaseID),
		"release_role":         strings.TrimSpace(observed.ReleaseRole),
		"runtime_id":           strings.TrimSpace(route.RuntimeID),
		"edge_id":              strings.TrimSpace(cfg.EdgeID),
		"trace_id":             strings.TrimSpace(observed.TraceID),
		"request_id":           strings.TrimSpace(observed.RequestID),
		"route_id":             strings.TrimSpace(route.RouteGeneration),
		"route_generation":     strings.TrimSpace(route.RouteGeneration),
		"decision_id":          strings.TrimSpace(route.DecisionID),
		"bundle_version":       strings.TrimSpace(observed.BundleVersion),
		"correlation_key":      correlationKey,
		"status_reason":        strings.TrimSpace(route.StatusReason),
		"lkg_generation":       strings.TrimSpace(lkgGeneration),
		"hostname":             firstNonEmpty(route.Hostname, observed.Host),
		"path_template":        model.NormalizeAppRoutePathPrefix(route.PathPrefix),
		"method":               strings.TrimSpace(observed.Method),
		"status_code":          observed.StatusCode,
		"status_class":         edgeStatusClass(observed.StatusCode),
		"platform_error_class": platformErrorClass,
		"origin_connected":     observed.OriginGotConn,
		"edge_group_id":        strings.TrimSpace(cfg.EdgeGroupID),
		"slot":                 strings.TrimSpace(cfg.EdgeSlot),
		"release_epoch":        strings.TrimSpace(cfg.EdgeReleaseEpoch),
		"duration_ms":          durationMilliseconds(observed.Duration),
		"ttfb_ms":              durationMilliseconds(observed.TTFB),
		"upstream_ms":          durationMilliseconds(observed.Upstream),
		"bytes_in":             nonNegativeInt64(observed.RequestBytes),
		"bytes_out":            nonNegativeInt64(observed.ResponseBytes),
		"streaming":            observed.Streaming,
		"request_source":       edgeRequestSourceForObservation(observed),
		"health_probe":         observed.HealthProbe,
		"health_probe_id":      strings.TrimSpace(observed.HealthProbeID),
		"cache_warmup_id":      strings.TrimSpace(observed.CacheWarmupID),
		"error_type":           edgeObservationErrorType(observed),
		"summary_json":         string(summaryJSON),
	}
}

const edgeReleaseEvidenceLatencyThreshold = 5 * time.Second

// A proxy can observe any three digits. Only 500 through 599 carry
// a Service failure attribution across the paired hop.
const maxObservedStatus = 999

func edgeServerError(status int) bool {
	return status >= 500 && status < 600
}

func edgePlatformErrorClass(observed edgeProxyObservation) string {
	if observed.ClientCanceled {
		return model.PlatformErrorClassNone
	}
	if observed.ResponseWriteErrorKind != "" {
		// A downstream write can fail without an explicit client cancellation
		// (for example, a server write deadline). Do not call it an origin
		// failure, or silently use it as successful release evidence.
		return model.PlatformErrorClassEvidenceUnknown
	}
	if class := model.PlatformErrorClassForRouteStatus(observed.Route.Status, observed.Route.StatusReason); class != model.PlatformErrorClassNone {
		return class
	}
	if edgeServerError(observed.StatusCode) && !observed.RequestBodyStreamFallback && observed.RequestBodyBufferError != "" {
		return model.PlatformErrorClassEdgeBodyBuffer
	}
	if strings.TrimSpace(observed.OriginDNSError) != "" {
		return model.PlatformErrorClassOriginDNS
	}
	if strings.TrimSpace(observed.OriginConnectError) != "" {
		return model.PlatformErrorClassOriginConnect
	}
	if strings.TrimSpace(observed.UpstreamError) != "" {
		return model.PlatformErrorClassOriginUnavailable
	}
	if observed.StatusCode > 599 {
		return model.PlatformErrorClassEvidenceUnknown
	}
	if edgeServerError(observed.StatusCode) {
		switch observed.ServiceOutcome {
		case "transport":
			return model.PlatformErrorClassOriginUnavailable
		case "admission", "withdrawn", "unknown":
			return model.PlatformErrorClassEvidenceUnknown
		}
		if observed.PeerFallback {
			// A connected peer can itself generate a proxy error. Its HTTP
			// response alone does not prove that the app was reached.
			return model.PlatformErrorClassEvidenceUnknown
		}
		if observed.Proxied && observed.OriginGotConn {
			return model.PlatformErrorClassOriginConnectedApp5xx
		}
		if observed.Proxied {
			return model.PlatformErrorClassOriginUnavailable
		}
		return model.PlatformErrorClassEvidenceUnknown
	}
	if !observed.Streaming && (observed.TTFB > edgeReleaseEvidenceLatencyThreshold || observed.Duration > edgeReleaseEvidenceLatencyThreshold) {
		return model.PlatformErrorClassLatencyRegression
	}
	return model.PlatformErrorClassNone
}

func edgeOriginResolutionMode(route model.EdgeRouteBinding) string {
	if scope := strings.TrimSpace(route.UpstreamScope); scope != "" {
		return scope
	}
	if kind := strings.TrimSpace(route.UpstreamKind); kind != "" {
		return kind
	}
	if len(route.Upstreams) == 0 {
		return "unknown"
	}
	for _, upstream := range route.Upstreams {
		if scope := strings.TrimSpace(upstream.UpstreamScope); scope != "" {
			return scope
		}
		if kind := strings.TrimSpace(upstream.UpstreamKind); kind != "" {
			return kind
		}
	}
	return "unknown"
}

func edgeStatusClass(statusCode int) string {
	if statusCode <= 0 {
		return ""
	}
	return fmt.Sprintf("%dxx", statusCode/100)
}

func edgeObservationErrorType(observed edgeProxyObservation) string {
	if observed.ClientCanceled {
		return "client_closed"
	}
	if observed.ResponseWriteErrorKind != "" {
		return "response_write_error"
	}
	if strings.TrimSpace(observed.UpstreamError) != "" {
		return "upstream_error"
	}
	switch {
	case observed.StatusCode > 599:
		return "nonstandard_status"
	case edgeServerError(observed.StatusCode):
		return "server_error"
	case observed.StatusCode >= 400:
		return "client_error"
	default:
		return ""
	}
}

func durationMilliseconds(value time.Duration) int64 {
	if value <= 0 {
		return 0
	}
	return value.Milliseconds()
}

func nonNegativeInt64(value int64) int64 {
	if value < 0 {
		return 0
	}
	return value
}

func edgeTraceIDFromRequest(r *http.Request) string {
	if r == nil {
		return ""
	}
	traceparent := strings.TrimSpace(r.Header.Get("traceparent"))
	parts := strings.Split(traceparent, "-")
	if len(parts) >= 4 && len(parts[1]) == 32 && !allZeroHex(parts[1]) {
		return strings.ToLower(parts[1])
	}
	return ""
}

func edgeTraceIDForProxy(r *http.Request) string {
	if traceID := edgeTraceIDFromRequest(r); traceID != "" {
		return traceID
	}
	var random [16]byte
	if _, err := rand.Read(random[:]); err == nil && !allZeroHex(hex.EncodeToString(random[:])) {
		return hex.EncodeToString(random[:])
	}
	sequence := atomic.AddUint64(&edgeProxyRequestSequence, 1)
	sum := sha256.Sum256([]byte(fmt.Sprintf("%d:%d", time.Now().UnixNano(), sequence)))
	return hex.EncodeToString(sum[:16])
}

func edgeTraceparentForProxy(traceID string, edgeRequestID string) string {
	traceID = strings.ToLower(strings.TrimSpace(traceID))
	if len(traceID) != 32 || allZeroHex(traceID) {
		traceID = edgeTraceIDForProxy(nil)
	}
	spanID := edgeSpanIDForProxy(edgeRequestID)
	return "00-" + traceID + "-" + spanID + "-01"
}

func edgeSpanIDForProxy(edgeRequestID string) string {
	edgeRequestID = strings.TrimSpace(edgeRequestID)
	if edgeRequestID == "" {
		edgeRequestID = fmt.Sprintf("%d", time.Now().UnixNano())
	}
	sum := sha256.Sum256([]byte(edgeRequestID))
	spanID := hex.EncodeToString(sum[:8])
	if allZeroHex(spanID) {
		return "0000000000000001"
	}
	return spanID
}

func edgeRequestIDFromRequest(r *http.Request) string {
	if r == nil {
		return ""
	}
	return edgeRequestIDFromHeader(r.Header)
}

func edgeRequestIDFromHeader(header http.Header) string {
	if header == nil {
		return ""
	}
	for _, headerName := range []string{"X-Request-Id", "X-Request-ID", "X-Correlation-ID"} {
		if value := strings.TrimSpace(header.Get(headerName)); value != "" {
			return value
		}
	}
	return ""
}

func edgeRequestIDForProxy(r *http.Request) string {
	if r != nil {
		if value := strings.TrimSpace(r.Header.Get(edgeRequestIDHeader)); value != "" {
			return value
		}
	}
	sequence := atomic.AddUint64(&edgeProxyRequestSequence, 1)
	return fmt.Sprintf("edge_%x_%x", time.Now().UnixNano(), sequence)
}

func edgeClientIPFromRequest(r *http.Request) string {
	if r == nil {
		return ""
	}
	if forwarded := lastForwardedForValue(r.Header.Values("X-Forwarded-For")); forwarded != "" {
		return forwarded
	}
	if realIP := strings.TrimSpace(r.Header.Get("X-Real-IP")); realIP != "" {
		return realIP
	}
	if host, _, err := net.SplitHostPort(strings.TrimSpace(r.RemoteAddr)); err == nil {
		return host
	}
	return strings.TrimSpace(r.RemoteAddr)
}

func edgeClientRemoteAddrFromRequest(r *http.Request) string {
	if r == nil {
		return ""
	}
	if value := strings.TrimSpace(r.Header.Get(edgeClientRemoteAddrHeader)); value != "" {
		return value
	}
	return strings.TrimSpace(r.RemoteAddr)
}

func allZeroHex(value string) bool {
	value = strings.TrimSpace(value)
	if value == "" {
		return true
	}
	for _, r := range value {
		if r != '0' {
			return false
		}
	}
	return true
}
