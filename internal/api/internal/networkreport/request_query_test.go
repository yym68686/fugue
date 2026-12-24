package networkreport

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"reflect"
	"testing"
	"time"
)

// Run the production query against a private table with the same JSON extract
// types as the collector. No network or credentials are needed.
func TestClickHouseUploadGaps(t *testing.T) {
	ch := os.Getenv("FUGUE_TEST_CLICKHOUSE")
	if ch == "" {
		t.Skip("set FUGUE_TEST_CLICKHOUSE to the clickhouse binary for the local SQL test")
	}
	now := time.Date(2026, time.January, 1, 0, 10, 0, 0, time.UTC)
	var input bytes.Buffer
	add := func(id string, fields map[string]any) {
		t.Helper()
		p := map[string]any{"request_source": "external", "edge_request_id": id, "protocol": "HTTP/2.0",
			"request_content_length": 300000, "request_body_read_bytes": 180000, "request_body_buffered": true, "request_body_complete": false, "request_body_buffer_ms": 61000, "body_read_block_ms": 60500, "last_body_byte_ms": 500, "max_read_gap_ms": 100}
		for k, v := range fields {
			p[k] = v
		}
		summary, err := json.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		err = json.NewEncoder(&input).Encode(map[string]any{"ts": "2026-01-01 00:09:01.100", "edge_id": "edge", "duration_ms": 62000, "status_code": 499, "summary_json": string(summary)})
		if err != nil {
			t.Fatal(err)
		}
	}
	// The last empty read takes 60s, even though no two successful reads are far apart.
	add("interrupted", map[string]any{"client_canceled": true})
	add("no-first-byte", map[string]any{"request_body_read_bytes": 0, "last_body_byte_ms": 0, "max_read_gap_ms": 0, "body_read_block_ms": 61000})
	// Observed wait supersedes the old conservative estimate. Strictly above 5s counts.
	add("exact", map[string]any{"body_read_block_ms": 7000, "last_body_byte_ms": 4000, "final_read_wait_ms": 5001})
	add("threshold", map[string]any{"body_read_block_ms": 7000, "last_body_byte_ms": 4000, "final_read_wait_ms": 5000})
	add("slow-write", map[string]any{"body_read_block_ms": 400, "file_write_ms": 60000})
	add("earlier-gap", map[string]any{"last_body_byte_ms": 61000, "max_read_gap_ms": 30000})
	add("success", map[string]any{"request_body_complete": true, "request_body_read_bytes": 300000, "origin_response_wait_ms": 61000})
	add("unbuffered", map[string]any{"request_body_buffered": false})
	add("missing-count", map[string]any{"request_body_read_bytes": nil})
	add("missing-last", map[string]any{"last_body_byte_ms": nil})
	add("unknown-completion", map[string]any{"request_body_complete": nil})
	add("unknown-gap", map[string]any{"max_read_gap_ms": nil})
	add("probe", map[string]any{"health_probe": true})
	for _, node := range []string{"", "edge"} {
		r := New(now, "15m", node, "5000")
		n := r.Add("edge")
		runLocalReport(t, ch, r, input.Bytes())
		check := func(where string, m Metrics) {
			if v := m["stall_ratio"]; v.Samples != 11 || v.Value != 4.0/11 {
				t.Errorf("%s stalls = %+v, want 4 of 11", where, v)
			}
			if v := m["gap_p95_ms"]; v.Samples != 11 || v.Value < 60000 {
				t.Errorf("%s P95 gap = %+v, want at least 60s", where, v)
			}
		}
		check("node", n.Metrics)
		if node == "" {
			check("summary", r.Summary)
			continue
		}
		check("h2", n.Protocol("h2").Metrics)
		check("series", r.Point(n, now.Add(-time.Minute)))
		if len(n.Sizes) != 1 || !reflect.DeepEqual(n.Sizes[0].Stalls, []int{6, 1, 1, 3}) {
			t.Errorf("size buckets = %+v", n.Sizes)
		}
		var gaps []int
		for _, cause := range n.Slow {
			if cause.Cause == "read_gap" {
				for _, eg := range cause.Examples {
					if eg.Gap != nil {
						gaps = append(gaps, *eg.Gap)
					}
				}
			}
		}
		if len(gaps) != 2 || gaps[0]+gaps[1] != 121000 {
			t.Errorf("dominant read gap examples = %v, want both terminal gaps", gaps)
		}
	}
}

func runLocalReport(t *testing.T, ch string, r *Report, input []byte) {
	t.Helper()
	cmd := exec.Command(ch, "local", "--table", "fixture", "--structure", "ts DateTime64(3, 'UTC'), request_id String, edge_id String, duration_ms UInt32, status_code UInt16, bytes_in UInt64, summary_json String", "--input-format", "JSONEachRow", "--query", "CREATE TABLE request_facts ENGINE=MergeTree ORDER BY () AS SELECT * FROM fixture;\n"+r.RequestQuery())
	cmd.Stdin = bytes.NewReader(input)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	raw, err := cmd.Output()
	if err != nil {
		t.Fatalf("local query: %v: %s", err, stderr.String())
	}
	rows := []map[string]any{}
	for _, line := range bytes.Split(bytes.TrimSpace(raw), []byte("\n")) {
		var row map[string]any
		if err := json.Unmarshal(line, &row); err != nil {
			t.Fatal(err)
		}
		rows = append(rows, row)
	}
	r.Requests(rows)
}

func TestClickHouseStatusClasses(t *testing.T) {
	ch := os.Getenv("FUGUE_TEST_CLICKHOUSE")
	if ch == "" {
		t.Skip("set FUGUE_TEST_CLICKHOUSE to the clickhouse binary for the local SQL test")
	}
	now := time.Date(2026, time.January, 1, 0, 10, 0, 0, time.UTC)
	var input bytes.Buffer
	for _, code := range []int{200, 400, 499, 500, 599, 600, 999} {
		row := map[string]any{"ts": "2026-01-01 00:09:01.100", "edge_id": "edge", "status_code": code,
			"summary_json": `{"request_source":"external","protocol":"HTTP/2.0"}`}
		if err := json.NewEncoder(&input).Encode(row); err != nil {
			t.Fatal(err)
		}
	}
	check := func(scope string, m Metrics) {
		t.Helper()
		got := m["failure_ratio"]
		if got.Samples != 7 || got.Value != 2.0/7 {
			t.Errorf("%s HTTP 5xx ratio = %+v, want only 500 and 599 among seven external requests", scope, got)
		}
	}
	for _, detail := range []string{"", "edge"} {
		r := New(now, "15m", detail, "5000")
		node := r.Add("edge")
		runLocalReport(t, ch, r, input.Bytes())
		check("node", node.Metrics)
		if detail == "" {
			check("summary", r.Summary)
		} else {
			check("protocol", node.Protocol("h2").Metrics)
			check("series", r.Point(node, now.Add(-time.Minute)))
		}
	}
}
