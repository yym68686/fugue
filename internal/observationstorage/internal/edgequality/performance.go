package edgequality

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"fugue/internal/model"
)

func (s Repository) ListEdgeQualityRollups(hostname, window string, since time.Time) ([]model.EdgeQualityRollup, error) {
	hostname = normalizeEdgePerformanceHostname(hostname)
	window = strings.TrimSpace(strings.ToLower(window))
	return s.pgListEdgeQualityRollups(hostname, window, since)
}

func (s Repository) RecordEdgePerformanceSamples(samples []model.EdgePerformanceSample, pruneBefore time.Time) error {
	if len(samples) == 0 && pruneBefore.IsZero() {
		return nil
	}
	return s.pgRecordEdgePerformanceSamples(samples, pruneBefore)
}

func (s Repository) ListEdgePerformanceSamples(hostname string, since time.Time) ([]model.EdgePerformanceSample, error) {
	hostname = normalizeEdgePerformanceHostname(hostname)
	return s.pgListEdgePerformanceSamples(hostname, "", since)
}

// ListEdgePerformanceSamplesForEdge keeps node-specific diagnostics scoped to
// the requested edge. The previous caller loaded every edge's raw sample into
// one slice and filtered by edge ID in the API layer, which made a seven-day
// table grow into multi-gigabyte allocation bursts.
func (s Repository) ListEdgePerformanceSamplesForEdge(edgeID string, since time.Time) ([]model.EdgePerformanceSample, error) {
	return s.pgListEdgePerformanceSamples("", strings.TrimSpace(strings.ToLower(edgeID)), since)
}

const pgRecordEdgePerformanceSampleInsertSQL = `
INSERT INTO fugue_edge_performance_samples (
	id, edge_id, edge_group_id, hostname, path_prefix, method, traffic_class, client_country, client_region, client_asn, runtime_region,
	route_generation, cache_status, dns_policy, tls_handshake_ms, ttfb_ms, upstream_ms,
	total_ms, status_code, sample_count, cache_hit_count, cache_observation_count,
	error_count, upload_request_count, body_buffer_count, body_read_block_ms, file_write_ms,
	upload_effective_bps, min_window_bps, max_read_gap_ms, request_body_bytes, request_body_read_bytes,
	body_incomplete_count, body_read_error_count, response_write_ms, response_bytes, response_egress_bps,
	origin_dns_ms, origin_connect_ms, origin_endpoint_connect_ms, origin_request_write_ms, origin_response_wait_ms, origin_ttfb_ms,
	origin_total_ms, streaming_request_count, websocket_request_count, sse_request_count, client_cancel_count,
	active_requests, active_body_buffers, goroutine_count, memory_alloc_bytes,
	client_tcp_rtt_ms, client_tcp_min_rtt_ms, client_tcp_rttvar_ms, client_tcp_total_retrans,
	client_tcp_retrans_rate, client_tcp_bytes_retrans, client_tcp_bytes_retrans_rate,
	client_tcp_total_rto, client_tcp_rto_rate, client_tcp_delivery_rate_bps, origin_failure_class, sampled_at
) VALUES (
	$1, $2, $3, $4, $5, $6, $7, $8,
	$9, $10, $11, $12, $13, $14,
	$15, $16, $17, $18, $19,
	$20, $21, $22, $23, $24,
	$25, $26, $27, $28, $29,
	$30, $31, $32, $33, $34,
	$35, $36, $37, $38, $39,
	$40, $41, $42, $43, $44,
	$45, $46, $47, $48, $49,
	$50, $51, $52, $53, $54,
	$55, $56, $57, $58, $59,
	$60, $61, $62, $63, $64
)
ON CONFLICT (id) DO UPDATE SET
	edge_id = EXCLUDED.edge_id,
	edge_group_id = EXCLUDED.edge_group_id,
	hostname = EXCLUDED.hostname,
	path_prefix = EXCLUDED.path_prefix,
	method = EXCLUDED.method,
	traffic_class = EXCLUDED.traffic_class,
	client_country = EXCLUDED.client_country,
	client_region = EXCLUDED.client_region,
	client_asn = EXCLUDED.client_asn,
	runtime_region = EXCLUDED.runtime_region,
	route_generation = EXCLUDED.route_generation,
	cache_status = EXCLUDED.cache_status,
	dns_policy = EXCLUDED.dns_policy,
	tls_handshake_ms = EXCLUDED.tls_handshake_ms,
	ttfb_ms = EXCLUDED.ttfb_ms,
	upstream_ms = EXCLUDED.upstream_ms,
	total_ms = EXCLUDED.total_ms,
	status_code = EXCLUDED.status_code,
	sample_count = EXCLUDED.sample_count,
	cache_hit_count = EXCLUDED.cache_hit_count,
	cache_observation_count = EXCLUDED.cache_observation_count,
	error_count = EXCLUDED.error_count,
	upload_request_count = EXCLUDED.upload_request_count,
	body_buffer_count = EXCLUDED.body_buffer_count,
	body_read_block_ms = EXCLUDED.body_read_block_ms,
	file_write_ms = EXCLUDED.file_write_ms,
	upload_effective_bps = EXCLUDED.upload_effective_bps,
	min_window_bps = EXCLUDED.min_window_bps,
	max_read_gap_ms = EXCLUDED.max_read_gap_ms,
	request_body_bytes = EXCLUDED.request_body_bytes,
	request_body_read_bytes = EXCLUDED.request_body_read_bytes,
	body_incomplete_count = EXCLUDED.body_incomplete_count,
	body_read_error_count = EXCLUDED.body_read_error_count,
	response_write_ms = EXCLUDED.response_write_ms,
	response_bytes = EXCLUDED.response_bytes,
	response_egress_bps = EXCLUDED.response_egress_bps,
	origin_dns_ms = EXCLUDED.origin_dns_ms,
	origin_connect_ms = EXCLUDED.origin_connect_ms,
	origin_endpoint_connect_ms = EXCLUDED.origin_endpoint_connect_ms,
	origin_request_write_ms = EXCLUDED.origin_request_write_ms,
	origin_response_wait_ms = EXCLUDED.origin_response_wait_ms,
	origin_ttfb_ms = EXCLUDED.origin_ttfb_ms,
	origin_total_ms = EXCLUDED.origin_total_ms,
	streaming_request_count = EXCLUDED.streaming_request_count,
	websocket_request_count = EXCLUDED.websocket_request_count,
	sse_request_count = EXCLUDED.sse_request_count,
	client_cancel_count = EXCLUDED.client_cancel_count,
	active_requests = EXCLUDED.active_requests,
	active_body_buffers = EXCLUDED.active_body_buffers,
	goroutine_count = EXCLUDED.goroutine_count,
	memory_alloc_bytes = EXCLUDED.memory_alloc_bytes,
	client_tcp_rtt_ms = EXCLUDED.client_tcp_rtt_ms,
	client_tcp_min_rtt_ms = EXCLUDED.client_tcp_min_rtt_ms,
	client_tcp_rttvar_ms = EXCLUDED.client_tcp_rttvar_ms,
	client_tcp_total_retrans = EXCLUDED.client_tcp_total_retrans,
	client_tcp_retrans_rate = EXCLUDED.client_tcp_retrans_rate,
	client_tcp_bytes_retrans = EXCLUDED.client_tcp_bytes_retrans,
	client_tcp_bytes_retrans_rate = EXCLUDED.client_tcp_bytes_retrans_rate,
	client_tcp_total_rto = EXCLUDED.client_tcp_total_rto,
	client_tcp_rto_rate = EXCLUDED.client_tcp_rto_rate,
	client_tcp_delivery_rate_bps = EXCLUDED.client_tcp_delivery_rate_bps,
	origin_failure_class = EXCLUDED.origin_failure_class,
	sampled_at = EXCLUDED.sampled_at
`

func (s Repository) pgRecordEdgePerformanceSamples(samples []model.EdgePerformanceSample, pruneBefore time.Time) error {
	ctx := context.Background()
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return fmt.Errorf("begin edge performance sample transaction: %w", err)
	}
	defer tx.Rollback()

	if !pruneBefore.IsZero() {
		allowed, err := s.requestPrune(ctx, tx, pruneBefore)
		if err != nil {
			return fmt.Errorf("prune edge performance samples: %w", err)
		}
		if allowed {
			if _, err := tx.ExecContext(ctx, `DELETE FROM fugue_edge_performance_samples WHERE sampled_at < $1`, pruneBefore); err != nil {
				return fmt.Errorf("prune edge performance samples: %w", err)
			}
		}
	}
	for _, sample := range samples {
		normalized, err := normalizeEdgePerformanceSampleForStore(sample, time.Now().UTC())
		if err != nil {
			continue
		}
		if normalized.ID == "" {
			normalized.ID = model.NewID("edge_perf")
		}
		if _, err := tx.ExecContext(ctx, pgRecordEdgePerformanceSampleInsertSQL,
			normalized.ID,
			normalized.EdgeID,
			normalized.EdgeGroupID,
			normalized.Hostname,
			normalized.PathPrefix,
			normalized.Method,
			normalized.TrafficClass,
			normalized.ClientCountry,
			normalized.ClientRegion,
			normalized.ClientASN,
			normalized.RuntimeRegion,
			normalized.RouteGeneration,
			normalized.CacheStatus,
			normalized.DNSPolicy,
			normalized.TLSHandshakeMS,
			normalized.TTFBMS,
			normalized.UpstreamMS,
			normalized.TotalMS,
			normalized.StatusCode,
			normalized.SampleCount,
			normalized.CacheHitCount,
			normalized.CacheObservationCount,
			normalized.ErrorCount,
			normalized.UploadRequestCount,
			normalized.BodyBufferCount,
			normalized.BodyReadBlockMS,
			normalized.FileWriteMS,
			normalized.UploadEffectiveBPS,
			normalized.MinWindowBPS,
			normalized.MaxReadGapMS,
			normalized.RequestBodyBytes,
			normalized.RequestBodyReadBytes,
			normalized.BodyIncompleteCount,
			normalized.BodyReadErrorCount,
			normalized.ResponseWriteMS,
			normalized.ResponseBytes,
			normalized.ResponseEgressBPS,
			normalized.OriginDNSMS,
			normalized.OriginConnectMS,
			normalized.OriginEndpointConnectMS,
			normalized.OriginRequestWriteMS,
			normalized.OriginResponseWaitMS,
			normalized.OriginTTFBMS,
			normalized.OriginTotalMS,
			normalized.StreamingRequestCount,
			normalized.WebSocketRequestCount,
			normalized.SSERequestCount,
			normalized.ClientCancelCount,
			normalized.ActiveRequests,
			normalized.ActiveBodyBuffers,
			normalized.GoroutineCount,
			normalized.MemoryAllocBytes,
			normalized.ClientTCPRTTMS,
			normalized.ClientTCPMinRTTMS,
			normalized.ClientTCPRTTVarMS,
			normalized.ClientTCPTotalRetrans,
			normalized.ClientTCPRetransRate,
			normalized.ClientTCPBytesRetrans,
			normalized.ClientTCPBytesRetransRate,
			normalized.ClientTCPTotalRTO,
			normalized.ClientTCPRTORate,
			normalized.ClientTCPDeliveryBPS,
			normalized.OriginFailureClass,
			normalized.SampledAt,
		); err != nil {
			return fmt.Errorf("insert edge performance sample: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit edge performance sample transaction: %w", err)
	}
	return nil
}

func (s Repository) pgListEdgePerformanceSamples(hostname, edgeID string, since time.Time) ([]model.EdgePerformanceSample, error) {
	var samples []model.EdgePerformanceSample
	err := s.pgWalkEdgePerformanceSamples(context.Background(), hostname, edgeID, since, func(sample model.EdgePerformanceSample) error {
		samples = append(samples, sample)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return samples, nil
}

// WalkEdgePerformanceSamples visits the same ordered snapshot as List without
// retaining its raw rows.
func (s Repository) WalkEdgePerformanceSamples(ctx context.Context, hostname string, since time.Time, visit func(model.EdgePerformanceSample) error) error {
	if ctx == nil || visit == nil {
		return s.invalidInput
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	hostname = normalizeEdgePerformanceHostname(hostname)
	return s.pgWalkEdgePerformanceSamples(ctx, hostname, "", since, visit)
}

func (s Repository) pgWalkEdgePerformanceSamples(ctx context.Context, hostname, edgeID string, since time.Time, visit func(model.EdgePerformanceSample) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	query := `
SELECT id, edge_id, edge_group_id, hostname, client_country, client_region, client_asn, runtime_region,
	path_prefix, method, traffic_class,
	route_generation, cache_status, dns_policy, tls_handshake_ms, ttfb_ms, upstream_ms,
	total_ms, status_code, sample_count, cache_hit_count, cache_observation_count,
	error_count, upload_request_count, body_buffer_count, body_read_block_ms, file_write_ms,
	upload_effective_bps, min_window_bps, max_read_gap_ms, request_body_bytes, request_body_read_bytes,
	body_incomplete_count, body_read_error_count, response_write_ms, response_bytes, response_egress_bps,
	origin_dns_ms, origin_connect_ms, origin_endpoint_connect_ms, origin_request_write_ms, origin_response_wait_ms, origin_ttfb_ms,
	origin_total_ms, streaming_request_count, websocket_request_count, sse_request_count, client_cancel_count,
	active_requests, active_body_buffers, goroutine_count, memory_alloc_bytes,
	client_tcp_rtt_ms, client_tcp_min_rtt_ms, client_tcp_rttvar_ms, client_tcp_total_retrans,
	client_tcp_retrans_rate, client_tcp_bytes_retrans, client_tcp_bytes_retrans_rate,
	client_tcp_total_rto, client_tcp_rto_rate, client_tcp_delivery_rate_bps, origin_failure_class, sampled_at
FROM fugue_edge_performance_samples
WHERE 1=1
`
	args := []any{}
	if hostname != "" {
		args = append(args, hostname)
		query += fmt.Sprintf(" AND hostname = $%d", len(args))
	}
	if edgeID != "" {
		args = append(args, edgeID)
		query += fmt.Sprintf(" AND edge_id = $%d", len(args))
	}
	if !since.IsZero() {
		args = append(args, since)
		query += fmt.Sprintf(" AND sampled_at >= $%d", len(args))
	}
	query += " ORDER BY sampled_at ASC, hostname ASC, edge_group_id ASC, id ASC"

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("list edge performance samples: %w", err)
	}
	defer rows.Close()
	scanner := newEdgePerformanceSampleScanner()
	for rows.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		sample, err := scanner.scan(rows)
		if err != nil {
			return err
		}
		if err := visit(sample); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate edge performance samples: %w", err)
	}
	return nil
}

// A cursor owns one set of Scan destinations. Each result is a value copy,
// so callbacks and List callers can safely retain previously returned rows.
type edgePerformanceSampleScanner struct {
	sample                                                                                                            model.EdgePerformanceSample
	tlsHandshake, ttfb, upstream, total                                                                               sql.NullInt64
	bodyReadBlock, fileWrite, uploadEffective, minWindow, maxReadGap                                                  sql.NullInt64
	requestBodyBytes, requestBodyReadBytes, responseWrite, responseBytes, responseEgress                              sql.NullInt64
	originDNS, originConnect, originEndpointConnect, originWrite, originWait, originTTFB, originTotal                 sql.NullInt64
	memoryAlloc                                                                                                       sql.NullInt64
	clientTCPRTT, clientTCPMinRTT, clientTCPRTTVar, clientTCPRetransRate, clientTCPBytesRetransRate, clientTCPRTORate sql.NullFloat64
	clientTCPTotalRetrans, clientTCPBytesRetrans, clientTCPTotalRTO, clientTCPDeliveryBPS                             sql.NullInt64
	sampleCount, cacheHitCount, cacheObservationCount, errorCount                                                     sql.NullInt64
	uploadRequestCount, bodyBufferCount, bodyIncompleteCount, bodyReadErrorCount                                      sql.NullInt64
	streamingRequestCount, webSocketRequestCount, sseRequestCount, clientCancelCount                                  sql.NullInt64
	activeRequests, activeBodyBuffers, goroutineCount                                                                 sql.NullInt64
	targets                                                                                                           []any
}

func newEdgePerformanceSampleScanner() *edgePerformanceSampleScanner {
	s := &edgePerformanceSampleScanner{}
	s.targets = []any{
		&s.sample.ID,
		&s.sample.EdgeID,
		&s.sample.EdgeGroupID,
		&s.sample.Hostname,
		&s.sample.ClientCountry,
		&s.sample.ClientRegion,
		&s.sample.ClientASN,
		&s.sample.RuntimeRegion,
		&s.sample.PathPrefix,
		&s.sample.Method,
		&s.sample.TrafficClass,
		&s.sample.RouteGeneration,
		&s.sample.CacheStatus,
		&s.sample.DNSPolicy,
		&s.tlsHandshake,
		&s.ttfb,
		&s.upstream,
		&s.total,
		&s.sample.StatusCode,
		&s.sampleCount,
		&s.cacheHitCount,
		&s.cacheObservationCount,
		&s.errorCount,
		&s.uploadRequestCount,
		&s.bodyBufferCount,
		&s.bodyReadBlock,
		&s.fileWrite,
		&s.uploadEffective,
		&s.minWindow,
		&s.maxReadGap,
		&s.requestBodyBytes,
		&s.requestBodyReadBytes,
		&s.bodyIncompleteCount,
		&s.bodyReadErrorCount,
		&s.responseWrite,
		&s.responseBytes,
		&s.responseEgress,
		&s.originDNS,
		&s.originConnect,
		&s.originEndpointConnect,
		&s.originWrite,
		&s.originWait,
		&s.originTTFB,
		&s.originTotal,
		&s.streamingRequestCount,
		&s.webSocketRequestCount,
		&s.sseRequestCount,
		&s.clientCancelCount,
		&s.activeRequests,
		&s.activeBodyBuffers,
		&s.goroutineCount,
		&s.memoryAlloc,
		&s.clientTCPRTT,
		&s.clientTCPMinRTT,
		&s.clientTCPRTTVar,
		&s.clientTCPTotalRetrans,
		&s.clientTCPRetransRate,
		&s.clientTCPBytesRetrans,
		&s.clientTCPBytesRetransRate,
		&s.clientTCPTotalRTO,
		&s.clientTCPRTORate,
		&s.clientTCPDeliveryBPS,
		&s.sample.OriginFailureClass,
		&s.sample.SampledAt,
	}
	return s
}
func (s *edgePerformanceSampleScanner) scan(row sqlScanner) (model.EdgePerformanceSample, error) {
	s.sample = model.EdgePerformanceSample{}

	if err := row.Scan(s.targets...); err != nil {
		return model.EdgePerformanceSample{}, fmt.Errorf("scan edge performance sample: %w", err)
	}
	s.sample.TLSHandshakeMS = edgePerformanceInt64FromNull(s.tlsHandshake)
	s.sample.TTFBMS = edgePerformanceInt64FromNull(s.ttfb)
	s.sample.UpstreamMS = edgePerformanceInt64FromNull(s.upstream)
	s.sample.TotalMS = edgePerformanceInt64FromNull(s.total)
	if s.sampleCount.Valid {
		s.sample.SampleCount = int(s.sampleCount.Int64)
	}
	if s.cacheHitCount.Valid {
		s.sample.CacheHitCount = int(s.cacheHitCount.Int64)
	}
	if s.cacheObservationCount.Valid {
		s.sample.CacheObservationCount = int(s.cacheObservationCount.Int64)
	}
	if s.errorCount.Valid {
		s.sample.ErrorCount = int(s.errorCount.Int64)
	}
	s.sample.BodyReadBlockMS = edgePerformanceInt64FromNull(s.bodyReadBlock)
	s.sample.FileWriteMS = edgePerformanceInt64FromNull(s.fileWrite)
	s.sample.UploadEffectiveBPS = edgePerformanceInt64FromNull(s.uploadEffective)
	s.sample.MinWindowBPS = edgePerformanceInt64FromNull(s.minWindow)
	s.sample.MaxReadGapMS = edgePerformanceInt64FromNull(s.maxReadGap)
	s.sample.RequestBodyBytes = edgePerformanceInt64FromNull(s.requestBodyBytes)
	s.sample.RequestBodyReadBytes = edgePerformanceInt64FromNull(s.requestBodyReadBytes)
	s.sample.ResponseWriteMS = edgePerformanceInt64FromNull(s.responseWrite)
	s.sample.ResponseBytes = edgePerformanceInt64FromNull(s.responseBytes)
	s.sample.ResponseEgressBPS = edgePerformanceInt64FromNull(s.responseEgress)
	s.sample.OriginDNSMS = edgePerformanceInt64FromNull(s.originDNS)
	s.sample.OriginConnectMS = edgePerformanceInt64FromNull(s.originConnect)
	s.sample.OriginEndpointConnectMS = edgePerformanceInt64FromNull(s.originEndpointConnect)
	s.sample.OriginRequestWriteMS = edgePerformanceInt64FromNull(s.originWrite)
	s.sample.OriginResponseWaitMS = edgePerformanceInt64FromNull(s.originWait)
	s.sample.OriginTTFBMS = edgePerformanceInt64FromNull(s.originTTFB)
	s.sample.OriginTotalMS = edgePerformanceInt64FromNull(s.originTotal)
	s.sample.MemoryAllocBytes = edgePerformanceInt64FromNull(s.memoryAlloc)
	s.sample.ClientTCPRTTMS = edgePerformanceFloat64FromNull(s.clientTCPRTT)
	s.sample.ClientTCPMinRTTMS = edgePerformanceFloat64FromNull(s.clientTCPMinRTT)
	s.sample.ClientTCPRTTVarMS = edgePerformanceFloat64FromNull(s.clientTCPRTTVar)
	s.sample.ClientTCPTotalRetrans = edgePerformanceInt64FromNull(s.clientTCPTotalRetrans)
	s.sample.ClientTCPRetransRate = edgePerformanceFloat64FromNull(s.clientTCPRetransRate)
	s.sample.ClientTCPBytesRetrans = edgePerformanceInt64FromNull(s.clientTCPBytesRetrans)
	s.sample.ClientTCPBytesRetransRate = edgePerformanceFloat64FromNull(s.clientTCPBytesRetransRate)
	s.sample.ClientTCPTotalRTO = edgePerformanceInt64FromNull(s.clientTCPTotalRTO)
	s.sample.ClientTCPRTORate = edgePerformanceFloat64FromNull(s.clientTCPRTORate)
	s.sample.ClientTCPDeliveryBPS = edgePerformanceInt64FromNull(s.clientTCPDeliveryBPS)
	if s.uploadRequestCount.Valid {
		s.sample.UploadRequestCount = int(s.uploadRequestCount.Int64)
	}
	if s.bodyBufferCount.Valid {
		s.sample.BodyBufferCount = int(s.bodyBufferCount.Int64)
	}
	if s.bodyIncompleteCount.Valid {
		s.sample.BodyIncompleteCount = int(s.bodyIncompleteCount.Int64)
	}
	if s.bodyReadErrorCount.Valid {
		s.sample.BodyReadErrorCount = int(s.bodyReadErrorCount.Int64)
	}
	if s.streamingRequestCount.Valid {
		s.sample.StreamingRequestCount = int(s.streamingRequestCount.Int64)
	}
	if s.webSocketRequestCount.Valid {
		s.sample.WebSocketRequestCount = int(s.webSocketRequestCount.Int64)
	}
	if s.sseRequestCount.Valid {
		s.sample.SSERequestCount = int(s.sseRequestCount.Int64)
	}
	if s.clientCancelCount.Valid {
		s.sample.ClientCancelCount = int(s.clientCancelCount.Int64)
	}
	if s.activeRequests.Valid {
		s.sample.ActiveRequests = int(s.activeRequests.Int64)
	}
	if s.activeBodyBuffers.Valid {
		s.sample.ActiveBodyBuffers = int(s.activeBodyBuffers.Int64)
	}
	if s.goroutineCount.Valid {
		s.sample.GoroutineCount = int(s.goroutineCount.Int64)
	}
	return s.sample, nil
}

const pgUpsertRollupColumns = `
INSERT INTO fugue_edge_quality_rollups (
	window_name, window_started_at, window_ended_at, hostname, traffic_class, method, path_prefix_bucket,
	client_scope_kind, client_scope_value, edge_group_id, edge_id,
	sample_count, request_count, error_count, error_rate,
	cache_hit_count, cache_observation_count, cache_hit_rate,
	p50_ttfb_ms, p95_ttfb_ms, p99_ttfb_ms, avg_upstream_ms, avg_total_ms,
	avg_origin_dns_ms, avg_origin_connect_ms, avg_origin_request_write_ms, avg_origin_response_wait_ms,
	avg_origin_ttfb_ms, avg_origin_total_ms,
	avg_upload_effective_bps, p10_upload_effective_bps, avg_min_window_bps, p10_min_window_bps,
	p95_max_read_gap_ms, avg_body_read_block_ms, body_incomplete_rate, body_read_error_rate,
	avg_response_egress_bps, p10_response_egress_bps, p95_response_write_ms, client_cancel_rate,
	avg_client_tcp_rtt_ms, avg_client_tcp_min_rtt_ms, avg_client_tcp_rttvar_ms,
	client_tcp_retrans_rate, client_tcp_bytes_retrans_rate, client_tcp_rto_rate,
	avg_client_tcp_delivery_rate_bps, avg_active_requests, avg_active_body_buffers,
	avg_goroutine_count, avg_memory_alloc_bytes, confidence, score, score_breakdown_json, updated_at
) VALUES `

const pgUpsertRollupConflict = `
ON CONFLICT (window_name, window_started_at, hostname, traffic_class, method, path_prefix_bucket, client_scope_kind, client_scope_value, edge_group_id, edge_id)
DO UPDATE SET
	window_ended_at = EXCLUDED.window_ended_at,
	sample_count = EXCLUDED.sample_count,
	request_count = EXCLUDED.request_count,
	error_count = EXCLUDED.error_count,
	error_rate = EXCLUDED.error_rate,
	cache_hit_count = EXCLUDED.cache_hit_count,
	cache_observation_count = EXCLUDED.cache_observation_count,
	cache_hit_rate = EXCLUDED.cache_hit_rate,
	p50_ttfb_ms = EXCLUDED.p50_ttfb_ms,
	p95_ttfb_ms = EXCLUDED.p95_ttfb_ms,
	p99_ttfb_ms = EXCLUDED.p99_ttfb_ms,
	avg_upstream_ms = EXCLUDED.avg_upstream_ms,
	avg_total_ms = EXCLUDED.avg_total_ms,
	avg_origin_dns_ms = EXCLUDED.avg_origin_dns_ms,
	avg_origin_connect_ms = EXCLUDED.avg_origin_connect_ms,
	avg_origin_request_write_ms = EXCLUDED.avg_origin_request_write_ms,
	avg_origin_response_wait_ms = EXCLUDED.avg_origin_response_wait_ms,
	avg_origin_ttfb_ms = EXCLUDED.avg_origin_ttfb_ms,
	avg_origin_total_ms = EXCLUDED.avg_origin_total_ms,
	avg_upload_effective_bps = EXCLUDED.avg_upload_effective_bps,
	p10_upload_effective_bps = EXCLUDED.p10_upload_effective_bps,
	avg_min_window_bps = EXCLUDED.avg_min_window_bps,
	p10_min_window_bps = EXCLUDED.p10_min_window_bps,
	p95_max_read_gap_ms = EXCLUDED.p95_max_read_gap_ms,
	avg_body_read_block_ms = EXCLUDED.avg_body_read_block_ms,
	body_incomplete_rate = EXCLUDED.body_incomplete_rate,
	body_read_error_rate = EXCLUDED.body_read_error_rate,
	avg_response_egress_bps = EXCLUDED.avg_response_egress_bps,
	p10_response_egress_bps = EXCLUDED.p10_response_egress_bps,
	p95_response_write_ms = EXCLUDED.p95_response_write_ms,
	client_cancel_rate = EXCLUDED.client_cancel_rate,
	avg_client_tcp_rtt_ms = EXCLUDED.avg_client_tcp_rtt_ms,
	avg_client_tcp_min_rtt_ms = EXCLUDED.avg_client_tcp_min_rtt_ms,
	avg_client_tcp_rttvar_ms = EXCLUDED.avg_client_tcp_rttvar_ms,
	client_tcp_retrans_rate = EXCLUDED.client_tcp_retrans_rate,
	client_tcp_bytes_retrans_rate = EXCLUDED.client_tcp_bytes_retrans_rate,
	client_tcp_rto_rate = EXCLUDED.client_tcp_rto_rate,
	avg_client_tcp_delivery_rate_bps = EXCLUDED.avg_client_tcp_delivery_rate_bps,
	avg_active_requests = EXCLUDED.avg_active_requests,
	avg_active_body_buffers = EXCLUDED.avg_active_body_buffers,
	avg_goroutine_count = EXCLUDED.avg_goroutine_count,
	avg_memory_alloc_bytes = EXCLUDED.avg_memory_alloc_bytes,
	confidence = EXCLUDED.confidence,
	score = EXCLUDED.score,
	score_breakdown_json = EXCLUDED.score_breakdown_json,
	updated_at = EXCLUDED.updated_at
`

func pgApplyEdgeQualityRollups(ctx context.Context, tx *sql.Tx, rollups []model.EdgeQualityRollup, retentionBefore map[string]time.Time, now time.Time) error {
	for window, before := range retentionBefore {
		window = strings.TrimSpace(strings.ToLower(window))
		if window == "" || before.IsZero() {
			continue
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM fugue_edge_quality_rollups WHERE window_name = $1 AND window_ended_at < $2`, window, before); err != nil {
			return fmt.Errorf("prune edge quality rollups: %w", err)
		}
	}
	return pgUpsertEdgeQualityRollups(ctx, tx, rollups, now)
}

const rollupWriteBatchSize = 128
const rollupWriteColumns = 56

// Keep the PostgreSQL bind count well below the protocol limit and cache the
// recurring full-batch statement. The last partial batch is also parameterized.
var pgUpsertEdgeQualityRollupSQL = rollupUpsertSQL(1)
var pgUpsertFullEdgeQualityRollupSQL = rollupUpsertSQL(rollupWriteBatchSize)

func rollupUpsertSQL(rows int) string {
	var query strings.Builder
	query.WriteString(pgUpsertRollupColumns)
	for row := 0; row < rows; row++ {
		if row > 0 {
			query.WriteByte(',')
		}
		query.WriteByte('(')
		for col := 1; col <= rollupWriteColumns; col++ {
			if col > 1 {
				query.WriteByte(',')
			}
			query.WriteByte('$')
			query.WriteString(strconv.Itoa(row*rollupWriteColumns + col))
		}
		query.WriteByte(')')
	}
	query.WriteString(pgUpsertRollupConflict)
	return query.String()
}

type rollupConflictKey struct {
	windowStartMicros                                                       int64
	window, host, traffic, method, path, scopeKind, scopeValue, group, edge string
}

func pgUpsertEdgeQualityRollups(ctx context.Context, tx *sql.Tx, rollups []model.EdgeQualityRollup, now time.Time) error {
	if len(rollups) == 0 {
		return nil
	}
	capacity := min(len(rollups), rollupWriteBatchSize)
	keys := make(map[rollupConflictKey]struct{}, capacity)
	args := make([]any, 0, capacity*rollupWriteColumns)
	flush := func() error {
		rows := len(keys)
		if rows == 0 {
			return nil
		}
		statement := pgUpsertFullEdgeQualityRollupSQL
		if rows == 1 {
			statement = pgUpsertEdgeQualityRollupSQL
		} else if rows < rollupWriteBatchSize {
			statement = rollupUpsertSQL(rows)
		}
		if _, err := tx.ExecContext(ctx, statement, args...); err != nil {
			return fmt.Errorf("upsert edge quality rollup: %w", err)
		}
		clear(keys)
		clear(args)
		args = args[:0]
		return nil
	}
	for _, rollup := range rollups {
		normalized := normalizeEdgeQualityRollupForStore(rollup, now)
		if normalized.Window == "" || normalized.Hostname == "" || normalized.EdgeGroupID == "" {
			continue
		}
		breakdownJSON, err := json.Marshal(normalized.ScoreBreakdown)
		if err != nil {
			return fmt.Errorf("marshal edge quality score breakdown: %w", err)
		}
		key := rollupConflictKey{
			windowStartMicros: normalized.WindowStartedAt.UnixMicro(), // Match pgx's PostgreSQL timestamptz precision.
			window:            normalized.Window, host: normalized.Hostname, traffic: normalized.TrafficClass, method: normalized.Method,
			path: normalized.PathPrefixBucket, scopeKind: normalized.ClientScopeKind, scopeValue: normalized.ClientScopeValue,
			group: normalized.EdgeGroupID, edge: normalized.EdgeID,
		}
		// A multi-row upsert cannot affect the same PostgreSQL row twice. Flush
		// before duplicates to preserve the previous ordered last-write behavior.
		if _, repeated := keys[key]; repeated || len(keys) == rollupWriteBatchSize {
			if err := flush(); err != nil {
				return err
			}
		}
		keys[key] = struct{}{}
		args = append(args,
			normalized.Window,
			normalized.WindowStartedAt,
			normalized.WindowEndedAt,
			normalized.Hostname,
			normalized.TrafficClass,
			normalized.Method,
			normalized.PathPrefixBucket,
			normalized.ClientScopeKind,
			normalized.ClientScopeValue,
			normalized.EdgeGroupID,
			normalized.EdgeID,
			normalized.SampleCount,
			normalized.RequestCount,
			normalized.ErrorCount,
			normalized.ErrorRate,
			normalized.CacheHitCount,
			normalized.CacheObservationCount,
			normalized.CacheHitRate,
			normalized.P50TTFBMS,
			normalized.P95TTFBMS,
			normalized.P99TTFBMS,
			normalized.AvgUpstreamMS,
			normalized.AvgTotalMS,
			normalized.AvgOriginDNSMS,
			normalized.AvgOriginConnectMS,
			normalized.AvgOriginRequestWriteMS,
			normalized.AvgOriginResponseWaitMS,
			normalized.AvgOriginTTFBMS,
			normalized.AvgOriginTotalMS,
			normalized.AvgUploadEffectiveBPS,
			normalized.P10UploadEffectiveBPS,
			normalized.AvgMinWindowBPS,
			normalized.P10MinWindowBPS,
			normalized.P95MaxReadGapMS,
			normalized.AvgBodyReadBlockMS,
			normalized.BodyIncompleteRate,
			normalized.BodyReadErrorRate,
			normalized.AvgResponseEgressBPS,
			normalized.P10ResponseEgressBPS,
			normalized.P95ResponseWriteMS,
			normalized.ClientCancelRate,
			normalized.AvgClientTCPRTTMS,
			normalized.AvgClientTCPMinRTTMS,
			normalized.AvgClientTCPRTTVarMS,
			normalized.ClientTCPRetransRate,
			normalized.ClientTCPBytesRetransRate,
			normalized.ClientTCPRTORate,
			normalized.AvgClientTCPDeliveryBPS,
			normalized.AvgActiveRequests,
			normalized.AvgActiveBodyBuffers,
			normalized.AvgGoroutineCount,
			normalized.AvgMemoryAllocBytes,
			normalized.Confidence,
			normalized.Score,
			breakdownJSON,
			normalized.UpdatedAt,
		)
	}
	return flush()
}

func (s Repository) pgListEdgeQualityRollups(hostname, window string, since time.Time) ([]model.EdgeQualityRollup, error) {
	query := `
SELECT window_name, window_started_at, window_ended_at, hostname, traffic_class, method, path_prefix_bucket,
	client_scope_kind, client_scope_value, edge_group_id, edge_id,
	sample_count, request_count, error_count, error_rate,
	cache_hit_count, cache_observation_count, cache_hit_rate,
	p50_ttfb_ms, p95_ttfb_ms, p99_ttfb_ms, avg_upstream_ms, avg_total_ms,
	avg_origin_dns_ms, avg_origin_connect_ms, avg_origin_request_write_ms, avg_origin_response_wait_ms,
	avg_origin_ttfb_ms, avg_origin_total_ms,
	avg_upload_effective_bps, p10_upload_effective_bps, avg_min_window_bps, p10_min_window_bps,
	p95_max_read_gap_ms, avg_body_read_block_ms, body_incomplete_rate, body_read_error_rate,
	avg_response_egress_bps, p10_response_egress_bps, p95_response_write_ms, client_cancel_rate,
	avg_client_tcp_rtt_ms, avg_client_tcp_min_rtt_ms, avg_client_tcp_rttvar_ms,
	client_tcp_retrans_rate, client_tcp_bytes_retrans_rate, client_tcp_rto_rate,
	avg_client_tcp_delivery_rate_bps, avg_active_requests, avg_active_body_buffers,
	avg_goroutine_count, avg_memory_alloc_bytes, confidence, score, score_breakdown_json, updated_at
FROM fugue_edge_quality_rollups
WHERE 1=1
`
	args := []any{}
	if hostname != "" {
		args = append(args, hostname)
		query += fmt.Sprintf(" AND hostname = $%d", len(args))
	}
	if window != "" {
		args = append(args, window)
		query += fmt.Sprintf(" AND window_name = $%d", len(args))
	}
	if !since.IsZero() {
		args = append(args, since)
		query += fmt.Sprintf(" AND window_ended_at >= $%d", len(args))
	}
	query += " ORDER BY window_ended_at ASC, hostname ASC, traffic_class ASC, client_scope_kind ASC, client_scope_value ASC, edge_group_id ASC, edge_id ASC"

	rows, err := s.db.QueryContext(context.Background(), query, args...)
	if err != nil {
		return nil, fmt.Errorf("list edge quality rollups: %w", err)
	}
	defer rows.Close()

	var rollups []model.EdgeQualityRollup
	for rows.Next() {
		var rollup model.EdgeQualityRollup
		var breakdownJSON []byte
		if err := rows.Scan(
			&rollup.Window,
			&rollup.WindowStartedAt,
			&rollup.WindowEndedAt,
			&rollup.Hostname,
			&rollup.TrafficClass,
			&rollup.Method,
			&rollup.PathPrefixBucket,
			&rollup.ClientScopeKind,
			&rollup.ClientScopeValue,
			&rollup.EdgeGroupID,
			&rollup.EdgeID,
			&rollup.SampleCount,
			&rollup.RequestCount,
			&rollup.ErrorCount,
			&rollup.ErrorRate,
			&rollup.CacheHitCount,
			&rollup.CacheObservationCount,
			&rollup.CacheHitRate,
			&rollup.P50TTFBMS,
			&rollup.P95TTFBMS,
			&rollup.P99TTFBMS,
			&rollup.AvgUpstreamMS,
			&rollup.AvgTotalMS,
			&rollup.AvgOriginDNSMS,
			&rollup.AvgOriginConnectMS,
			&rollup.AvgOriginRequestWriteMS,
			&rollup.AvgOriginResponseWaitMS,
			&rollup.AvgOriginTTFBMS,
			&rollup.AvgOriginTotalMS,
			&rollup.AvgUploadEffectiveBPS,
			&rollup.P10UploadEffectiveBPS,
			&rollup.AvgMinWindowBPS,
			&rollup.P10MinWindowBPS,
			&rollup.P95MaxReadGapMS,
			&rollup.AvgBodyReadBlockMS,
			&rollup.BodyIncompleteRate,
			&rollup.BodyReadErrorRate,
			&rollup.AvgResponseEgressBPS,
			&rollup.P10ResponseEgressBPS,
			&rollup.P95ResponseWriteMS,
			&rollup.ClientCancelRate,
			&rollup.AvgClientTCPRTTMS,
			&rollup.AvgClientTCPMinRTTMS,
			&rollup.AvgClientTCPRTTVarMS,
			&rollup.ClientTCPRetransRate,
			&rollup.ClientTCPBytesRetransRate,
			&rollup.ClientTCPRTORate,
			&rollup.AvgClientTCPDeliveryBPS,
			&rollup.AvgActiveRequests,
			&rollup.AvgActiveBodyBuffers,
			&rollup.AvgGoroutineCount,
			&rollup.AvgMemoryAllocBytes,
			&rollup.Confidence,
			&rollup.Score,
			&breakdownJSON,
			&rollup.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan edge quality rollup: %w", err)
		}
		if len(breakdownJSON) > 0 {
			_ = json.Unmarshal(breakdownJSON, &rollup.ScoreBreakdown)
		}
		rollups = append(rollups, normalizeEdgeQualityRollupForStore(rollup, time.Now().UTC()))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate edge quality rollups: %w", err)
	}
	return rollups, nil
}

func normalizeEdgePerformanceSampleForStore(sample model.EdgePerformanceSample, now time.Time) (model.EdgePerformanceSample, error) {
	sample.ID = strings.TrimSpace(sample.ID)
	sample.EdgeID = strings.TrimSpace(strings.ToLower(sample.EdgeID))
	sample.EdgeGroupID = strings.TrimSpace(strings.ToLower(sample.EdgeGroupID))
	sample.Hostname = normalizeEdgePerformanceHostname(sample.Hostname)
	sample.PathPrefix = model.NormalizeAppRoutePathPrefix(sample.PathPrefix)
	sample.Method = strings.ToUpper(strings.TrimSpace(sample.Method))
	sample.TrafficClass = strings.TrimSpace(strings.ToLower(sample.TrafficClass))
	sample.ClientCountry = strings.TrimSpace(strings.ToLower(sample.ClientCountry))
	sample.ClientRegion = strings.TrimSpace(strings.ToLower(sample.ClientRegion))
	sample.ClientASN = strings.TrimSpace(strings.ToLower(sample.ClientASN))
	sample.RuntimeRegion = strings.TrimSpace(strings.ToLower(sample.RuntimeRegion))
	sample.RouteGeneration = strings.TrimSpace(sample.RouteGeneration)
	sample.CacheStatus = strings.TrimSpace(strings.ToLower(sample.CacheStatus))
	sample.DNSPolicy = strings.TrimSpace(strings.ToLower(sample.DNSPolicy))
	sample.OriginFailureClass = normalizeEdgeFailureClass(sample.OriginFailureClass)
	if sample.SampledAt.IsZero() {
		sample.SampledAt = now
	}
	if sample.EdgeGroupID == "" || sample.Hostname == "" {
		return model.EdgePerformanceSample{}, errInvalidPerformanceSample
	}
	if sample.SampleCount <= 0 {
		sample.SampleCount = 1
	}
	if sample.CacheHitCount < 0 {
		sample.CacheHitCount = 0
	}
	if sample.CacheObservationCount < sample.CacheHitCount {
		sample.CacheObservationCount = sample.CacheHitCount
	}
	if sample.ErrorCount < 0 {
		sample.ErrorCount = 0
	}
	if sample.UploadRequestCount < 0 {
		sample.UploadRequestCount = 0
	}
	if sample.BodyBufferCount < 0 {
		sample.BodyBufferCount = 0
	}
	if sample.BodyIncompleteCount < 0 {
		sample.BodyIncompleteCount = 0
	}
	if sample.BodyReadErrorCount < 0 {
		sample.BodyReadErrorCount = 0
	}
	if sample.StreamingRequestCount < 0 {
		sample.StreamingRequestCount = 0
	}
	if sample.WebSocketRequestCount < 0 {
		sample.WebSocketRequestCount = 0
	}
	if sample.SSERequestCount < 0 {
		sample.SSERequestCount = 0
	}
	if sample.ClientCancelCount < 0 {
		sample.ClientCancelCount = 0
	}
	if sample.ActiveRequests < 0 {
		sample.ActiveRequests = 0
	}
	if sample.ActiveBodyBuffers < 0 {
		sample.ActiveBodyBuffers = 0
	}
	if sample.GoroutineCount < 0 {
		sample.GoroutineCount = 0
	}
	if sample.TLSHandshakeMS < 0 {
		sample.TLSHandshakeMS = 0
	}
	if sample.TTFBMS < 0 {
		sample.TTFBMS = 0
	}
	if sample.UpstreamMS < 0 {
		sample.UpstreamMS = 0
	}
	if sample.TotalMS < 0 {
		sample.TotalMS = 0
	}
	if sample.StatusCode < 0 {
		sample.StatusCode = 0
	}
	if sample.BodyReadBlockMS < 0 {
		sample.BodyReadBlockMS = 0
	}
	if sample.FileWriteMS < 0 {
		sample.FileWriteMS = 0
	}
	if sample.UploadEffectiveBPS < 0 {
		sample.UploadEffectiveBPS = 0
	}
	if sample.MinWindowBPS < 0 {
		sample.MinWindowBPS = 0
	}
	if sample.MaxReadGapMS < 0 {
		sample.MaxReadGapMS = 0
	}
	if sample.RequestBodyBytes < 0 {
		sample.RequestBodyBytes = 0
	}
	if sample.RequestBodyReadBytes < 0 {
		sample.RequestBodyReadBytes = 0
	}
	if sample.ResponseWriteMS < 0 {
		sample.ResponseWriteMS = 0
	}
	if sample.ResponseBytes < 0 {
		sample.ResponseBytes = 0
	}
	if sample.ResponseEgressBPS < 0 {
		sample.ResponseEgressBPS = 0
	}
	if sample.OriginDNSMS < 0 {
		sample.OriginDNSMS = 0
	}
	if sample.OriginConnectMS < 0 {
		sample.OriginConnectMS = 0
	}
	if sample.OriginEndpointConnectMS < 0 {
		sample.OriginEndpointConnectMS = 0
	}
	if sample.OriginRequestWriteMS < 0 {
		sample.OriginRequestWriteMS = 0
	}
	if sample.OriginResponseWaitMS < 0 {
		sample.OriginResponseWaitMS = 0
	}
	if sample.OriginTTFBMS < 0 {
		sample.OriginTTFBMS = 0
	}
	if sample.OriginTotalMS < 0 {
		sample.OriginTotalMS = 0
	}
	if sample.MemoryAllocBytes < 0 {
		sample.MemoryAllocBytes = 0
	}
	if sample.ClientTCPRTTMS < 0 {
		sample.ClientTCPRTTMS = 0
	}
	if sample.ClientTCPMinRTTMS < 0 {
		sample.ClientTCPMinRTTMS = 0
	}
	if sample.ClientTCPRTTVarMS < 0 {
		sample.ClientTCPRTTVarMS = 0
	}
	if sample.ClientTCPTotalRetrans < 0 {
		sample.ClientTCPTotalRetrans = 0
	}
	if sample.ClientTCPRetransRate < 0 {
		sample.ClientTCPRetransRate = 0
	}
	if sample.ClientTCPBytesRetrans < 0 {
		sample.ClientTCPBytesRetrans = 0
	}
	if sample.ClientTCPBytesRetransRate < 0 {
		sample.ClientTCPBytesRetransRate = 0
	}
	if sample.ClientTCPTotalRTO < 0 {
		sample.ClientTCPTotalRTO = 0
	}
	if sample.ClientTCPRTORate < 0 {
		sample.ClientTCPRTORate = 0
	}
	if sample.ClientTCPDeliveryBPS < 0 {
		sample.ClientTCPDeliveryBPS = 0
	}
	return sample, nil
}

func normalizeEdgeFailureClass(value string) string {
	value = strings.TrimSpace(strings.ToLower(value))
	if value == "" {
		return ""
	}
	var b strings.Builder
	for _, r := range value {
		switch {
		case r >= 'a' && r <= 'z':
			b.WriteRune(r)
		case r >= '0' && r <= '9':
			b.WriteRune(r)
		case r == '.' || r == '_' || r == '-':
			b.WriteRune(r)
		}
	}
	return b.String()
}

func normalizeEdgeQualityRollupForStore(rollup model.EdgeQualityRollup, now time.Time) model.EdgeQualityRollup {
	rollup.Window = strings.TrimSpace(strings.ToLower(rollup.Window))
	rollup.Hostname = normalizeEdgePerformanceHostname(rollup.Hostname)
	rollup.TrafficClass = strings.TrimSpace(strings.ToLower(rollup.TrafficClass))
	rollup.Method = strings.ToUpper(strings.TrimSpace(rollup.Method))
	rollup.PathPrefixBucket = strings.TrimSpace(rollup.PathPrefixBucket)
	rollup.ClientScopeKind = strings.TrimSpace(strings.ToLower(rollup.ClientScopeKind))
	if rollup.ClientScopeKind == "" {
		rollup.ClientScopeKind = "global"
	}
	rollup.ClientScopeValue = normalizeEdgeQualityScopeValue(rollup.ClientScopeKind, rollup.ClientScopeValue)
	rollup.EdgeGroupID = strings.TrimSpace(strings.ToLower(rollup.EdgeGroupID))
	rollup.EdgeID = strings.TrimSpace(strings.ToLower(rollup.EdgeID))
	if rollup.WindowEndedAt.IsZero() && !rollup.WindowStartedAt.IsZero() {
		rollup.WindowEndedAt = rollup.WindowStartedAt
	}
	if rollup.WindowStartedAt.IsZero() && !rollup.WindowEndedAt.IsZero() {
		rollup.WindowStartedAt = rollup.WindowEndedAt
	}
	if rollup.UpdatedAt.IsZero() {
		rollup.UpdatedAt = now
	}
	if rollup.SampleCount < 0 {
		rollup.SampleCount = 0
	}
	if rollup.RequestCount < 0 {
		rollup.RequestCount = 0
	}
	if rollup.ErrorCount < 0 {
		rollup.ErrorCount = 0
	}
	if rollup.CacheHitCount < 0 {
		rollup.CacheHitCount = 0
	}
	if rollup.CacheObservationCount < rollup.CacheHitCount {
		rollup.CacheObservationCount = rollup.CacheHitCount
	}
	rollup.ErrorRate = clampEdgeQualityRate(rollup.ErrorRate)
	rollup.CacheHitRate = clampEdgeQualityRate(rollup.CacheHitRate)
	rollup.BodyIncompleteRate = clampEdgeQualityRate(rollup.BodyIncompleteRate)
	rollup.BodyReadErrorRate = clampEdgeQualityRate(rollup.BodyReadErrorRate)
	rollup.ClientCancelRate = clampEdgeQualityRate(rollup.ClientCancelRate)
	rollup.ClientTCPRetransRate = clampEdgeQualityRate(rollup.ClientTCPRetransRate)
	rollup.ClientTCPBytesRetransRate = clampEdgeQualityRate(rollup.ClientTCPBytesRetransRate)
	rollup.ClientTCPRTORate = clampEdgeQualityRate(rollup.ClientTCPRTORate)
	rollup.Confidence = clampEdgeQualityRate(rollup.Confidence)
	if rollup.ScoreBreakdown == nil {
		rollup.ScoreBreakdown = map[string]float64{}
	}
	return rollup
}

func normalizeEdgeQualityScopeValue(kind, value string) string {
	value = strings.TrimSpace(strings.ToLower(value))
	switch strings.TrimSpace(strings.ToLower(kind)) {
	case "global", "":
		return "global"
	default:
		return value
	}
}

func clampEdgeQualityRate(value float64) float64 {
	if value < 0 {
		return 0
	}
	if value > 1 {
		return 1
	}
	return value
}

func normalizeEdgePerformanceHostname(hostname string) string {
	return strings.Trim(strings.TrimSpace(strings.ToLower(hostname)), ".")
}

func edgePerformanceInt64FromNull(value sql.NullInt64) int64 {
	if !value.Valid {
		return 0
	}
	return value.Int64
}

func edgePerformanceFloat64FromNull(value sql.NullFloat64) float64 {
	if !value.Valid {
		return 0
	}
	return value.Float64
}
