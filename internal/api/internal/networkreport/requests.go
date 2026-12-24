package networkreport

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"
)

// HTTP5xx is shared by network charts, application diagnosis and the
// rollout timeline. A nonstandard three-digit status stays in request
// totals without being attributed to an HTTP error class.
const HTTP5xx = "status_code BETWEEN 500 AND 599"

// Extract all fields in a single JSON parse. Nullable timings distinguish
// unsupported telemetry on older Workers from measured zero-duration events.
func (r *Report) RequestQuery() string {
	fields := []string{"request_source String", "protocol String", "health_probe Bool", "client_canceled Bool", "origin_connect_error String", "edge_request_id String"}
	for _, k := range strings.Fields("request_content_length request_body_read_bytes request_body_buffer_ms final_read_wait_ms body_read_block_ms max_read_gap_ms last_body_byte_ms avg_bps response_write_ms max_response_write_ms dispatch_wait_ms file_write_ms origin_connect_ms origin_dns_ms origin_request_write_ms origin_response_wait_ms origin_ttfb_ms") {
		fields = append(fields, k+" Nullable(UInt32)")
	}
	fields = append(fields, "request_body_buffered Bool", "request_body_complete Nullable(Bool)", "edge_capacity_rejected Nullable(Bool)")
	group := "['node','all']"
	filter := ""
	if r.Detail != "" {
		// The node name is validated against both DNS syntax and cluster inventory.
		filter = " AND edge_id = '" + strings.ReplaceAll(strings.ReplaceAll(r.Detail, "\\", "\\\\"), "'", "\\'") + "'"
		group = `['node', concat('time:',toString(intDiv(toUnixTimestamp(ts),STEP)*STEP)),
    multiIf(p.protocol='HTTP/2.0','h2',p.protocol='HTTP/3.0','h3',''),
    if(upload,concat('size:',multiIf(size<131072,'0',size<1048576,'1',size<4194304,'2',size<8388608,'3','4')),''),
    if(duration_ms>STALL,concat('slow:',cause),'')]`
	}
	// Legacy facts lack final_read_wait_ms. The time blocked inside Read
	// before the last byte cannot exceed the entire elapsed time to that
	// byte. Subtracting the latter gives a conservative lower bound for
	// the terminal wait without attributing file writes or response time.
	query := `WITH
  JSONExtract(summary_json, 'Tuple(FIELDS)') AS p,
  greatest(ifNull(p.request_content_length,0),ifNull(p.request_body_read_bytes,0),bytes_in) AS size,
  size>0 AND isNotNull(p.max_read_gap_ms) AND isNotNull(p.body_read_block_ms) AS upload,
  coalesce(nullIf(p.avg_bps,0),nullIf(p.request_body_read_bytes,0)*1000.0/nullIf(p.last_body_byte_ms,0)) AS upload_rate,
  if(upload AND p.request_body_buffered AND p.request_body_complete=0
      AND p.request_body_buffer_ms IS NOT NULL
      AND p.request_content_length>p.request_body_read_bytes,
    coalesce(p.final_read_wait_ms,
      greatest(0,toInt64(least(p.body_read_block_ms,p.request_body_buffer_ms))-p.last_body_byte_ms),0),0) AS final_wait,
  if(upload, greatest(p.max_read_gap_ms,final_wait),p.max_read_gap_ms) AS read_gap_ms,
  p.max_response_write_ms AS writing,
  greatest(ifNull(p.dispatch_wait_ms,0),ifNull(p.file_write_ms,0),ifNull(p.origin_response_wait_ms,0),
    ifNull(p.origin_connect_ms,0),ifNull(p.origin_request_write_ms,0),ifNull(read_gap_ms,0),ifNull(writing,0)) AS peak,
  multiIf(peak<1000 OR peak*2<duration_ms,'unknown', peak=p.dispatch_wait_ms,'dispatch',
    peak=p.file_write_ms,'disk',peak=p.origin_response_wait_ms,'origin_wait',peak=p.origin_connect_ms,'origin_connect',
    peak=p.origin_request_write_ms,'origin_write',peak=read_gap_ms,'read_gap','response_write') AS cause,
  arrayJoin(GROUPS) AS bucket
 SELECT if(bucket='all','',edge_id) AS physical, bucket, count() AS requests,
  min(toUnixTimestamp(ts)) AS earliest, max(toUnixTimestamp(ts)) AS latest,
  countIf(` + HTTP5xx + `) AS failed, countIf(p.client_canceled) AS canceled,
  count(p.edge_capacity_rejected) AS admissions, countIf(p.edge_capacity_rejected) AS rejected,
  countIf(upload) AS uploads, maxIf(toUnixTimestamp(ts),upload) AS last_upload,
  countIf(upload AND read_gap_ms<1000) AS normal,
  countIf(upload AND read_gap_ms>STALL) AS stalled,
  countIf(upload AND read_gap_ms>=30000) AS extreme,
  count(p.request_body_complete) AS known_length, countIf(p.request_body_complete=0) AS incomplete,
  countIf(isNotNull(p.origin_connect_ms) OR p.origin_connect_error!='') AS attempted,
  countIf(p.origin_connect_error!='') AS connect_errors,
  quantilesTDigestIf(0.50,0.95,0.99)(p.body_read_block_ms,upload) AS reads,
  quantileTDigestIf(0.95)(read_gap_ms,upload) AS gap,
  AGGS
  groupArrayIf(5)(tuple(substring(hex(SHA256(if(empty(p.edge_request_id),request_id,p.edge_request_id))),1,16),
    duration_ms,p.body_read_block_ms,read_gap_ms,writing,p.dispatch_wait_ms,p.file_write_ms,
    p.origin_connect_ms,p.origin_request_write_ms,p.origin_response_wait_ms), startsWith(bucket,'slow:') AND (notEmpty(p.edge_request_id) OR notEmpty(request_id))) AS examples
 FROM request_facts
 PREWHERE ts >= fromUnixTimestamp64Milli(SINCE) AND ts < fromUnixTimestamp64Milli(UNTIL) AND edge_id!=''FILTER
 WHERE p.request_source='external' AND NOT p.health_probe AND bucket!=''
 GROUP BY physical,bucket
 SETTINGS max_threads=2, max_memory_usage=201326592, max_result_rows=1024, result_overflow_mode='throw',
  output_format_json_quote_64bit_integers=0
 FORMAT JSONEachRow`
	var aggs strings.Builder
	for _, m := range requestTimings {
		fmt.Fprintf(&aggs, "count(%s) AS n_%s, maxIf(toUnixTimestamp(ts),isNotNull(%s)) AS t_%s, quantileTDigest(%s)(%s) AS v_%s,\n", m.expr, m.key, m.expr, m.key, m.q, m.expr, m.key)
	}
	query = strings.ReplaceAll(query, "GROUPS", group)
	return strings.NewReplacer("FIELDS", strings.Join(fields, ","), "STEP", fmt.Sprint(r.Step), "STALL", fmt.Sprint(r.Stall),
		"SINCE", fmt.Sprint(r.Since.UnixMilli()), "UNTIL", fmt.Sprint(r.Generated.UnixMilli()), "FILTER", filter, "AGGS", aggs.String()).Replace(query)
}

var requestTimings = []struct{ key, expr, q string }{
	{"upload_bytes_sec", "upload_rate", "0.5"},
	{"write_p95_ms", "p.max_response_write_ms", "0.95"},
	{"dispatch_p95_ms", "p.dispatch_wait_ms", "0.95"},
	{"file_p95_ms", "p.file_write_ms", "0.95"},
	{"connect_p95_ms", "p.origin_connect_ms", "0.95"},
	{"dns_p95_ms", "p.origin_dns_ms", "0.95"},
	{"origin_write_p95_ms", "p.origin_request_write_ms", "0.95"},
	{"origin_wait_p95_ms", "p.origin_response_wait_ms", "0.95"},
	{"origin_ttfb_p95_ms", "p.origin_ttfb_ms", "0.95"},
}

func (r *Report) Requests(rows []map[string]any) {
	for _, row := range rows {
		bucket, _ := row["bucket"].(string)
		name, _ := row["physical"].(string)
		n := r.Find(name)
		if n == nil && bucket != "all" {
			continue
		}
		num := func(key string) int { v, _ := row[key].(float64); return int(v) }
		count := num("requests")
		if count <= 0 {
			continue
		}
		var m Metrics
		switch {
		case bucket == "all":
			m = r.Summary
		case bucket == "node":
			m = n.Metrics
			if first := num("earliest"); first > 0 {
				start := time.Unix(int64(first), 0).UTC()
				n.RequestsSince = &start
			}
		case bucket == "h2" || bucket == "h3":
			p := n.Protocol(bucket)
			p.Requests = &count
			m = p.Metrics
		case strings.HasPrefix(bucket, "time:"):
			m = r.Point(n, time.Unix(int64(num("latest")), 0))
		case strings.HasPrefix(bucket, "size:"):
			m = Metrics{}
			n.Sizes = append(n.Sizes, Bucket{Key: strings.TrimPrefix(bucket, "size:"), Metrics: m,
				Stalls: []int{num("normal"), num("uploads") - num("stalled") - num("normal"), num("stalled") - num("extreme"), num("extreme")}})
		case strings.HasPrefix(bucket, "slow:"):
			cause := Cause{Cause: strings.TrimPrefix(bucket, "slow:"), Count: count, Examples: []Example{}}
			data, _ := json.Marshal(row["examples"])
			var examples [][]json.RawMessage
			if json.Unmarshal(data, &examples) == nil {
				for _, vals := range examples {
					if len(vals) != 10 {
						continue
					}
					var e Example
					valid := true
					for i, target := range []any{&e.ID, &e.Duration, &e.Read, &e.Gap, &e.Write, &e.Dispatch, &e.File, &e.Connect, &e.OriginWrite, &e.OriginWait} {
						if json.Unmarshal(vals[i], target) != nil {
							valid = false
						}
					}
					if valid && len(e.ID) == 16 {
						cause.Examples = append(cause.Examples, e)
					}
				}
			}
			n.Slow = append(n.Slow, cause)
			continue
		}
		if m == nil {
			continue
		}
		latest := time.Unix(int64(num("latest")), 0)
		for _, ratio := range []struct {
			key, num string
			den      int
		}{
			{"failure_ratio", "failed", count}, {"cancel_ratio", "canceled", count}, {"rejected_ratio", "rejected", num("admissions")},
			{"incomplete_ratio", "incomplete", num("known_length")}, {"connect_failure_ratio", "connect_errors", num("attempted")},
		} {
			m.Set(ratio.key, float64(num(ratio.num))/float64(ratio.den), ratio.den, latest)
		}
		uploads := num("uploads")
		if uploads > 0 {
			at := time.Unix(int64(num("last_upload")), 0)
			m.Set("stall_ratio", float64(num("stalled"))/float64(uploads), uploads, at)
			if v, ok := row["gap"].(float64); ok {
				m.Set("gap_p95_ms", v, uploads, at)
			}
			if values, ok := row["reads"].([]any); ok && len(values) == 3 {
				for i, k := range []string{"read_p50_ms", "read_p95_ms", "read_p99_ms"} {
					if v, ok := values[i].(float64); ok {
						m.Set(k, v, uploads, at)
					}
				}
			}
		}
		for _, t := range requestTimings {
			if v, ok := row["v_"+t.key].(float64); ok {
				m.Set(t.key, v, num("n_"+t.key), time.Unix(int64(num("t_"+t.key)), 0))
			}
		}
	}
	if n := r.Find(r.Detail); n != nil {
		slices.SortFunc(n.Sizes, func(a, b Bucket) int { return strings.Compare(a.Key, b.Key) })
		slices.SortFunc(n.Slow, func(a, b Cause) int { return b.Count - a.Count })
		if total, ok := n.Metrics["failure_ratio"]; ok {
			for _, name := range []string{"h2", "h3"} {
				p := n.Protocol(name)
				if p.Requests != nil {
					p.Metrics.Set("share", float64(*p.Requests)/float64(total.Samples), total.Samples, total.Observed)
				}
			}
		}
	}
}
