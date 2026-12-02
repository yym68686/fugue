package main

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"fugue/internal/passiveasn/observation"
)

func TestPassiveASNStandbyMetricsDistinguishFreshAndUsableInputs(t *testing.T) {
	now := time.Now().UTC()
	var buffer bytes.Buffer
	result := observation.StandbyInputs{ObservedAt: now, Inventory: true, Mappings: true, EligibleFronts: 2, ReadyFronts: 1, DNSNodes: 1}
	writePassiveASNStandby(&buffer, result, true)
	for _, metric := range []string{
		"input_check_available 1.000000",
		"eligible_fronts 2.000000",
		"ready_fronts 1.000000",
		"dns_nodes 1.000000",
		"ready_dns 0.000000",
		"mapping_ready 0.000000",
	} {
		if !strings.Contains(buffer.String(), "fugue_edge_passive_asn_standby_"+metric) {
			t.Fatalf("missing %s: %s", metric, buffer.String())
		}
	}
	for _, at := range []time.Time{time.Time{}, now.Add(-3 * time.Minute), now.Add(time.Minute)} {
		buffer.Reset()
		result.ObservedAt = at
		writePassiveASNStandby(&buffer, result, true)
		if !strings.Contains(buffer.String(), "input_check_available 0.000000") || strings.Contains(buffer.String(), "ready_fronts") {
			t.Fatalf("stale or future evidence appeared usable: %s", buffer.String())
		}
	}
	buffer.Reset()
	result.ObservedAt = now
	writePassiveASNStandby(&buffer, result, false)
	if !strings.Contains(buffer.String(), "input_check_available 0.000000") || strings.Contains(buffer.String(), "ready_fronts") {
		t.Fatalf("failed evidence appeared usable: %s", buffer.String())
	}
}
