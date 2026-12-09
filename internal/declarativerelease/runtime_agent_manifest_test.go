package declarativerelease

import (
	"encoding/json"
	"fugue/internal/testkit"
	"os"
	"testing"
)

func TestRuntimeAgentCanaryCannotExecuteExistingBusinessWorkloads(t *testing.T) {
	raw, err := os.ReadFile("../../deploy/releases/runtime-agent-canary/resources.json")
	mustNoErr(t, err)
	var set struct {
		Items []map[string]any `json:"items"`
	}
	testkit.NoErr(t, json.Unmarshal(raw, &set))
	var deployment, pvc map[string]any
	for _, r := range set.Items {
		switch r["kind"] {
		case "Deployment":
			deployment = r
		case "PersistentVolumeClaim":
			pvc = r
		default:
			t.Fatal("unexpected authority-bearing canary resource", r["kind"])
		}
	}
	testkit.Require(t, !(deployment == nil || pvc == nil), "Agent must have independent execution and persistent state")
	meta := pvc["metadata"].(map[string]any)
	testkit.Require(t, meta["annotations"].(map[string]any)["fugue.pro/release-retain-on-rollback"] == "true", "rollback would erase durable Agent authority floors")
	spec := deployment["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	testkit.Require(t, spec["automountServiceAccountToken"] == false, "canary gained Kubernetes execution authority")
	testkit.Require(t, spec["securityContext"].(map[string]any)["fsGroup"] == nil, "fsGroup must not make protected checkpoints group-writable on remount")
	init := spec["initContainers"].([]any)[0].(map[string]any)
	testkit.Require(t, !(init["name"] != "state-permissions" || len(init["volumeMounts"].([]any)) != 1 || init["volumeMounts"].([]any)[0].(map[string]any)["name"] != "state"), "state permission repair must be confined to the canary volume")
	container := spec["containers"].([]any)[0].(map[string]any)
	env := map[string]any{}
	for _, r := range container["env"].([]any) {
		v := r.(map[string]any)
		if value, ok := v["value"]; ok && value == "" {
			t.Fatal("Kubernetes omits empty env values; declarations must not require their serialization")
		}
		env[v["name"].(string)] = v
	}
	testkit.Require(t, !(env["FUGUE_AGENT_APPLY_WITH_KUBECTL"].(map[string]any)["value"] != "false" || env["FUGUE_AGENT_EDGE_TRUST_FILE"] == nil || env["FUGUE_AGENT_EDGE_CHECKPOINT_FILE"] == nil), "canary execution/trust boundary missing")
	for _, name := range []string{"FUGUE_AGENT_RUNTIME_ID", "FUGUE_AGENT_RUNTIME_KEY"} {
		testkit.Require(t, !(env[name].(map[string]any)["valueFrom"] == nil || env[name].(map[string]any)["value"] != nil), "runtime identity was embedded in manifest")
	}
	for _, v := range spec["volumes"].([]any) {
		volume := v.(map[string]any)
		testkit.Require(t, !(volume["hostPath"] != nil || volume["emptyDir"] != nil), "canary must neither access host state nor discard its durable checkpoint")
	}
}
