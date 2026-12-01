package edgetopology

import (
	"bytes"
	"reflect"
	"strings"
	"testing"
)

const topologyFixture = `{
  "schema_version": "edge-topology/v1",
  "authority_cells": [
    {"id": "cell-a", "legacy_group_id": "edge-group-old-a"},
    {"id": "cell-b", "legacy_group_id": "edge-group-old-b"}
  ],
  "serving_pools": [{"id": "pool-public"}],
  "edges": [
    {"id": "edge-fixture-a", "authority_cell_id": "cell-a", "serving_pool_ids": ["pool-public"], "capabilities": ["http", "tls"], "failure_domains": {"host": "host-a"}},
    {"id": "edge-fixture-b", "authority_cell_id": "cell-b", "serving_pool_ids": ["pool-public"], "capabilities": ["http", "tls"], "failure_domains": {"host": "host-b"}},
    {"id": "edge-fixture-c", "authority_cell_id": "cell-b", "serving_pool_ids": ["pool-public"], "capabilities": ["http", "tls"], "failure_domains": {"host": "host-c"}}
  ]
}`

func fixtureIntent(t *testing.T) Intent {
	t.Helper()
	intent, err := Decode(strings.NewReader(topologyFixture))
	if err != nil {
		t.Fatal(err)
	}
	return intent
}

func TestTopologyRejectsAmbiguousOrCountryRisk(t *testing.T) {
	intent := fixtureIntent(t)
	intent.Edges[0].FailureDomains = map[string]string{"country": "us"}
	if err := intent.Validate(); err == nil || !strings.Contains(err.Error(), "failure domain") {
		t.Fatalf("country masquerading as a risk domain was accepted: %v", err)
	}
	intent = fixtureIntent(t)
	intent.Cells[1].LegacyGroupID = intent.Cells[0].LegacyGroupID
	if err := intent.Validate(); err == nil || !strings.Contains(err.Error(), "multiple authority cells") {
		t.Fatalf("ambiguous legacy group binding was accepted: %v", err)
	}
	intent = fixtureIntent(t)
	intent.Edges[1].ServingPoolIDs = []string{"pool-missing"}
	if err := intent.Validate(); err == nil || !strings.Contains(err.Error(), "unknown serving pool") {
		t.Fatalf("unknown serving pool was accepted: %v", err)
	}
	intent = fixtureIntent(t)
	intent.Edges[1].ID = intent.Edges[0].ID
	if err := intent.Validate(); err == nil {
		t.Fatal("duplicate Edge identity was accepted")
	}
}

func TestNeutralCellCanRetireLegacyGroupAlias(t *testing.T) {
	intent := fixtureIntent(t)
	intent.Cells[0].LegacyGroupID = ""
	if err := intent.Validate(); err != nil {
		t.Fatalf("neutral cell identity was rejected: %v", err)
	}
	audit := intent.Audit([]ObservedEdge{{ID: "edge-fixture-a", LegacyGroupID: "cell-a"}})
	if len(audit.MismatchedGroups) != 0 || len(audit.UnknownEdges) != 0 {
		t.Fatalf("neutral serving identity failed audit: %+v", audit)
	}
}

func TestDecodeRejectsUnknownAndTrailingFields(t *testing.T) {
	raw := []byte(topologyFixture)
	for _, value := range [][]byte{
		bytes.Replace(raw, []byte(`"schema_version"`), []byte(`"unknown_schema"`), 1),
		append(append([]byte(nil), raw...), []byte(`{"schema_version":"edge-topology/v1"}`)...),
	} {
		if _, err := Decode(bytes.NewReader(value)); err == nil {
			t.Fatal("invalid topology was accepted")
		}
	}
}

func TestAuditReportsDriftWithoutCreatingAuthorization(t *testing.T) {
	intent := fixtureIntent(t)
	observed := []ObservedEdge{
		{ID: "edge-fixture-b", LegacyGroupID: "edge-group-old-a"},
		{ID: "new-edge", LegacyGroupID: "edge-group-old-b"},
	}
	got := intent.Audit(observed)
	if !reflect.DeepEqual(got.UnknownEdges, []string{"new-edge"}) ||
		!reflect.DeepEqual(got.MismatchedGroups, []string{"edge-fixture-b"}) ||
		!reflect.DeepEqual(got.UnobservedEdges, []string{"edge-fixture-a", "edge-fixture-c"}) {
		t.Fatalf("unexpected topology drift: %+v", got)
	}
}
