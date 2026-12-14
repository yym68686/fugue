package api

import (
	"context"
	"io"
	"strings"
	"time"

	"fugue/internal/observability"
	"fugue/internal/runtimeobservation"
)

func (s *Server) operationObservations() *runtimeobservation.Operations {
	s.operationOnce.Do(func() {
		var err error
		s.operations, err = runtimeobservation.NewOperations(
			"consumer-assignment", "consumer-artifact", "consumer-resolve",
			"consumer-assignment-retry", "consumer-assignment-retry-ok", "consumer-assignment-retry-empty", "consumer-assignment-retry-exhausted",
			"traffic-source", "discovery-bundle", "dns-serving-facts", "node-policy", "node-desired-state",
			"discovery-selection-retry", "discovery-selection-recovered",
			"dns-snapshot-replacement-retry", "dns-snapshot-replacement-retry-verified",
			"agent-grant", "agent-cell-authorization", "agent-observation",
			"agent-cell-unavailable", "agent-observation-unavailable", "agent-authority-changed",
			"agent-evidence-expired", "agent-grant-constraint-unmet",
			"agent-capacity-node-unavailable", "agent-capacity-summary-unavailable", "agent-capacity-time-invalid",
			"agent-capacity-expired", "agent-capacity-pressure", "agent-capacity-node-changed",
			"agent-heartbeat-unavailable", "agent-route-proof-unavailable", "agent-route-binding-mismatch", "agent-observation-lease-short",
			"agent-request-no-eligible-node", "agent-request-no-verified-candidate",
			"agent-request-failure-authority", "agent-request-failure-runtime", "agent-request-failure-topology",
			"agent-request-failure-inventory", "agent-request-failure-observer", "agent-request-failure-cell-authorization",
			"agent-request-failure-observation", "agent-request-failure-inventory-recheck", "agent-request-failure-authority-recheck",
			"agent-request-failure-evidence-lease", "agent-request-failure-grant-constraint",
			"agent-publication-recapture", "agent-publication-recovered",
			"agent-response-ok", "agent-response-capture-failed", "agent-response-keyring-unavailable",
			"agent-response-signing-key-invalid", "agent-response-lease-short", "agent-response-authority-recheck-failed", "agent-response-sign-failed",
			"agent-response-context-deadline", "agent-response-context-canceled",
		)
		if err != nil {
			panic(err) // Fixed source-defined names are a programmer invariant.
		}
	})
	return s.operations
}

func (s *Server) observeOperation(stage string) func() {
	observations := s.operationObservations()
	start := time.Now()
	return func() { observations.Observe(stage, time.Since(start)) }
}

// OperationSnapshot is consumed by the local Live Diagnostics endpoint. Stage
// names are fixed; no request values, credentials or tenant IDs are recorded.
func (s *Server) OperationSnapshot(ctx context.Context) (any, error) {
	value, err := s.operationObservations().Snapshot(ctx)
	if err != nil {
		return nil, err
	}
	value.(map[string]any)["captures"] = s.captureSnapshot()
	return value, nil
}

// Export fixed stage names only. A request can share an observation with
// another waiter or need a second capture during a publication transition.
func (s *Server) writeAgentEdgeMetrics(w io.Writer) {
	const name = "fugue_agent_edge_stage_total"
	observability.WriteMetricHeader(w, name, "Agent Edge stages per API process. Request captures, observations and HTTP response outcomes are distinct counts.", "counter")
	for _, stage := range s.operationObservations().Stages() {
		if label, ok := strings.CutPrefix(stage.Stage, "agent-"); ok {
			observability.WriteMetricSample(w, name, map[string]string{"stage": label}, float64(stage.Count))
		}
	}
}
