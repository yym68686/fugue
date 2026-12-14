package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"fugue/internal/model"
	"fugue/internal/routeprobe"
	"fugue/internal/testkit"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestAgentResponseObservationsDistinguishCaptureFromSigningWithoutLeaking(t *testing.T) {
	for _, scenario := range []string{"success", "capture", "keyring", "offline"} {
		t.Run(scenario, func(t *testing.T) {
			f := setupAgentAuthorityFixture(t)
			want, code := "agent-response-ok", 200
			switch scenario {
			case "capture":
				want, code = "agent-response-capture-failed", 503
				f.s.agentEdgeProbe = func(context.Context, string, string, string, string, time.Duration) (routeprobe.Proof, error) {
					return routeprobe.Proof{}, errors.New("private diagnostic credential must not escape")
				}
			case "offline":
				want, code = "agent-response-capture-failed", 503
				nodes, _, err := f.s.store.ListActiveEdgeNodes("")
				mustNoErr(t, err)
				if len(nodes) == 0 {
					t.Fatal("fixture requires registered nodes")
				}
				for _, node := range nodes {
					node.Healthy = false
					node.Status = model.EdgeHealthUnhealthy
					_, _, err = f.s.store.UpdateEdgeHeartbeat(node)
					mustNoErr(t, err)
				}
			case "keyring":
				want, code = "agent-response-keyring-unavailable", 503
				f.s.agentEdgeSigningKeyFile = t.TempDir() + "/missing-private-keyring"
			}
			response := performJSONRequest(t, f.s, http.MethodGet, "/v1/agent/edge-candidates", f.runtimeKey, nil)
			testkit.Require(t, response.Code == code, response.Code, response.Body.String())
			testkit.Require(t, !(code == 503 && (!strings.Contains(response.Body.String(), errAgentEdgeUnavailable.Error()) || strings.Contains(response.Body.String(), "private"))), "public error contract changed or private diagnostic leaked", response.Body.String())
			value := testkit.Must(f.s.OperationSnapshot(context.Background()))(t)
			raw, _ := json.Marshal(value)
			var snapshot struct {
				Stages []struct {
					Stage string `json:"stage"`
					Count uint64 `json:"count"`
				} `json:"stages"`
			}
			testkit.Require(t, json.Unmarshal(raw, &snapshot) == nil, "invalid diagnostic snapshot")
			count := uint64(0)
			for _, stage := range snapshot.Stages {
				if strings.HasPrefix(stage.Stage, "agent-response-") {
					testkit.Require(t, !(stage.Stage == want && stage.Count != 1), stage)
					count += stage.Count
				}
			}
			testkit.Require(t, count == 1, "response did not have one exact fixed outcome", count)
			var metrics strings.Builder
			f.s.writeAgentEdgeMetrics(&metrics)
			for _, row := range snapshot.Stages {
				label, agent := strings.CutPrefix(row.Stage, "agent-")
				sample := fmt.Sprintf("fugue_agent_edge_stage_total{stage=%q} %d.000000\n", label, row.Count)
				if agent && strings.Count(metrics.String(), sample) != 1 {
					t.Fatalf("missing or duplicate diagnostic counter %q", sample)
				}
			}
			if strings.Contains(metrics.String(), "private") || strings.Contains(metrics.String(), f.runtimeKey) || strings.Contains(metrics.String(), "consumer-assignment") {
				t.Fatal("metric labels exposed a request value or unrelated operation")
			}
			if scenario == "capture" || scenario == "offline" {
				cause, other := "request-no-verified-candidate", "request-no-eligible-node"
				if scenario == "offline" {
					cause, other = other, cause
				}
				if !strings.Contains(metrics.String(), fmt.Sprintf("stage=%q} 0.000000", other)) {
					t.Fatalf("mixed failure causes: unexpected %s", other)
				}
				for _, name := range []string{"request-failure-grant-constraint", cause} {
					if !strings.Contains(metrics.String(), fmt.Sprintf("stage=%q} 1.000000", name)) {
						t.Errorf("missing %s for %s", name, scenario)
					}
				}
			}
		})
	}
}
