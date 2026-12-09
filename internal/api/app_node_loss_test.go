package api

import (
	"net/http"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestPatchAppNodeLossIsExplicitIdempotentAndValidatedBeforeOtherSettings(t *testing.T) {
	s, server, key, app := setupAppConfigTestServer(t, model.AppSpec{Image: "registry.example/service:one", Replicas: 1, RuntimeID: "runtime_managed_shared"})
	for _, policy := range []any{map[string]any{"mode": "unexpected"}, map[string]any{"mode": "wait", "toleration_seconds": 0}, map[string]any{"mode": "replace", "toleration_seconds": -1}} {
		mustJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID, key, map[string]any{"node_loss": policy, "image_mirror_limit": 99}, http.StatusBadRequest)
		current, _ := s.GetApp(app.ID)
		testkit.Require(t, current.Spec.ImageMirrorLimit == app.Spec.ImageMirrorLimit, "invalid policy partially changed configuration")
	}
	body := map[string]any{"node_loss": map[string]any{"mode": "replace", "toleration_seconds": 0}}
	r := mustJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID, key, body, http.StatusOK)
	var response struct {
		Operation      *model.Operation `json:"operation"`
		AlreadyCurrent bool             `json:"already_current"`
	}
	mustDecodeJSON(t, r, &response)
	testkit.Require(t, !(response.Operation == nil || response.Operation.Type != model.OperationTypeDeploy), "policy did not go through normal deployment")
	op, err := s.GetOperation(response.Operation.ID)
	testkit.Require(t, !(err != nil || op.DesiredSpec.NodeLoss == nil || op.DesiredSpec.NodeLoss.TolerationSeconds == nil || *op.DesiredSpec.NodeLoss.TolerationSeconds != 0), "explicit immediate replacement lost", err)
	testkit.Require(t, !(op.DesiredSpec.Replicas != 1 || op.DesiredSpec.RuntimeID != app.Spec.RuntimeID || op.DesiredSpec.Failover != nil), "policy provisioned implicit HA")
	completeNextManagedOperation(t, s)
	r = mustJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID, key, body, http.StatusOK)
	mustDecodeJSON(t, r, &response)
	testkit.Require(t, response.AlreadyCurrent, "equivalent policy repeatedly deployed")
}
