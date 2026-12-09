package edgeidentity

import (
	"bytes"
	"errors"
	"fugue/internal/testkit"
	"strings"
	"testing"
)

func TestAuthorizationScopeAndMetrics(t *testing.T) {
	var observations Observations
	unavailable := errors.New("credential lookup unavailable")
	lookup := func(token string) (string, string, bool, error) {
		switch token {
		case "saved":
			return "node-one", "group-one", true, nil
		case "unavailable":
			return "", "", false, unavailable
		case "":
			t.Fatal("empty token reached storage")
		}
		return "", "", false, nil
	}
	scope, allowed, err := observations.Authenticate("saved", "saved", lookup)
	testkit.Requiref(t, !(err != nil || !allowed || !scope.IsScoped() || scope.EdgeID() != "node-one" || scope.GroupID() != "group-one"), "scoped credentials must take precedence: %+v, %t, %v", scope, allowed, err)
	edge, group := "", ""
	if err := scope.Constrain(&edge, &group); err != nil || edge != "node-one" || group != "group-one" {
		t.Fatalf("expected authenticated defaults: %q, %q, %v", edge, group, err)
	}
	group = " GROUP-ONE "
	if err := scope.Constrain(&edge, &group); err != nil {
		t.Fatalf("expected same group to be accepted: %v", err)
	}
	group = "group-two"
	if err := scope.Constrain(&edge, &group); err == nil {
		t.Fatal("accepted a foreign group")
	}
	scope, allowed, err = observations.Authenticate("legacy", " legacy ", lookup)
	testkit.Requiref(t, !(err != nil || !allowed || scope.IsScoped()), "legacy fixture must be accepted without a scope: %+v, %t, %v", scope, allowed, err)
	for _, token := range []string{"", "unknown"} {
		if _, allowed, err := observations.Authenticate(token, "legacy", lookup); err != nil || allowed {
			t.Fatalf("unexpected authorization decision: %t, %v", allowed, err)
		}
	}
	if _, allowed, err := observations.Authenticate("unavailable", "unavailable", lookup); allowed || !errors.Is(err, unavailable) {
		t.Fatalf("lookup error must prevent legacy fallback: %t, %v", allowed, err)
	}
	observations.RecordNodeLookup(LookupMatched)
	observations.RecordNodeLookup(LookupMissing)
	observations.RecordNodeLookup(LookupError)
	observations.RecordNodeLookup(200)
	var metrics bytes.Buffer
	observations.WritePrometheus(&metrics)
	for _, want := range []string{
		`fugue_edge_authentications_total{method="scoped"} 1.000000`,
		`fugue_edge_authentications_total{method="legacy"} 1.000000`,
		`fugue_edge_authentications_total{method="denied"} 2.000000`,
		`fugue_node_updater_edge_identity_lookup_total{outcome="matched"} 1.000000`,
		`fugue_node_updater_edge_identity_lookup_total{outcome="missing"} 1.000000`,
		`fugue_node_updater_edge_identity_lookup_total{outcome="error"} 1.000000`,
	} {
		if !strings.Contains(metrics.String(), want) {
			t.Errorf("missing metric %q in %s", want, metrics.String())
		}
	}
	if strings.Count(metrics.String(), "{method=") != 3 || strings.Count(metrics.String(), "{outcome=") != 3 {
		t.Fatalf("unexpected metric series in %s", metrics.String())
	}
}
