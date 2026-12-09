package api

import (
	"net/http"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	runtimepkg "fugue/internal/runtime"
	"fugue/internal/testkit"
)

func TestClusterNodePolicyDisablesBuildsWhileKeepingSharedRuntime(t *testing.T) {
	t.Parallel()
	s := newStoreTestDatabase(t, "")
	labels := map[string]string{runtimepkg.SharedPoolLabelKey: runtimepkg.SharedPoolLabelValue, runtimepkg.BuildNodeLabelKey: runtimepkg.BuildNodeLabelValue, runtimepkg.BuilderRoleLabelKey: runtimepkg.NodeRoleLabelValue, runtimepkg.AppRuntimeRoleLabelKey: runtimepkg.NodeRoleLabelValue}
	kube := newBootstrapControlPlaneKubeServerWithLabels(t, labels)
	defer kube.Close()
	server := NewServer(s, auth.New(s, "bootstrap-secret"), nil, ServerConfig{})
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{client: kube.Client(), baseURL: kube.URL, bearerToken: "test-token"}, nil
	}
	for range 2 {
		mustJSONRequest(t, server, http.MethodPatch, "/v1/cluster/nodes/gcp1/policy", "bootstrap-secret", map[string]any{"allow_builds": false}, http.StatusOK)
		read := mustJSONRequest(t, server, http.MethodGet, "/v1/cluster/node-policies/gcp1", "bootstrap-secret", nil, http.StatusOK)
		var result struct {
			NodePolicy model.ClusterNodePolicyStatus `json:"node_policy"`
		}
		mustDecodeJSON(t, read, &result)
		p := result.NodePolicy
		testkit.Requiref(t, !(p.Policy == nil || p.Policy.AllowBuilds || p.Policy.EffectiveBuilds || !p.Policy.AllowSharedPool || !p.Policy.EffectiveSharedPool || !p.Policy.AllowAppRuntime || !p.Policy.EffectiveAppRuntime || !p.Reconciled), "build isolation did not preserve shared serving: %+v", p)
		testkit.Requiref(t, !(p.Labels[runtimepkg.BuildNodeLabelKey] != "false" || p.Labels[runtimepkg.BuilderRoleLabelKey] != "false"), "stale build labels: %v", p.Labels)
	}
}
