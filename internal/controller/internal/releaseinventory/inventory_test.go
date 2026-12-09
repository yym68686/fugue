package releaseinventory

import (
	"testing"

	"fugue/internal/runtime"
	"fugue/internal/testkit"
)

func TestSelectedKubernetesObjectsCannotRewriteCachedInventory(t *testing.T) {
	replica := map[string]any{"metadata": map[string]any{"name": "replica", "uid": "replica-uid",
		"ownerReferences": []any{map[string]any{"kind": "Deployment", "uid": "deployment-uid"}}}}
	pod := map[string]any{"metadata": map[string]any{"name": "pod", "labels": map[string]any{runtime.FugueLabelAppReleaseID: "old-release"},
		"ownerReferences": []any{map[string]any{"kind": "unexpected-owner-kind", "uid": "replica-uid"}}},
		"spec": map[string]any{"nodeName": "original-node"}}
	inv := index("namespace", []map[string]any{replica}, []map[string]any{pod})
	owned := map[string]string{"replica": "replica-uid"}
	// Even without its release label, the unexpected reference must remain
	// visible so the caller can reject the drift before making a decision.
	pods := inv.PodsForRelease("other-release", "", false, owned)
	testkit.Requiref(t, !(len(pods) != 1 || field(metadata(pods[0]), "name") != "pod"), "ownership drift was hidden: %v", pods)
	metadata(inv.ReplicasForDeployment("deployment-uid")[0])["uid"] = "changed"
	pods[0]["spec"].(map[string]any)["nodeName"] = "changed"
	testkit.Require(t, !(field(metadata(inv.ReplicasForDeployment("deployment-uid")[0]), "uid") != "replica-uid" ||
		inv.PodsForRelease("old-release", "", false, nil)[0]["spec"].(map[string]any)["nodeName"] != "original-node"), "a reader rewrote inventory that another reconciliation can reuse")
}
