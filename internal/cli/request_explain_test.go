package cli

import (
	"bytes"
	"encoding/json"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestRequestTimingsPrintOnlyObservedMeasurements(t *testing.T) {
	var r model.RequestExplainResponse
	if err := json.Unmarshal([]byte(`{"request_id":"fixture","found":true,"dispatch_wait_ms":0,"body_read_block_ms":13001,"timing_analysis":{"longest_observed":["body_read_block"],"shorter_observed":["dispatch_wait"],"missing":["origin_dns"],"next_evidence":["client_and_proxy_transfer"]}}`), &r); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := writeRequestExplain(&out, r); err != nil {
		t.Fatal(err)
	}
	testkit.ContainsAll(t, out.String(), "longest_observed=body_read_block", "next_evidence=client_and_proxy_transfer", "dispatch_wait_ms=0", "body_read_block_ms=13001", "missing=origin_dns", "external cause unconfirmed")
	testkit.NotContainsAny(t, out.String(), "client_tcp_rtt_ms=", "origin_dns_ms=", "status_code=0", "request_body_bytes=")
}
