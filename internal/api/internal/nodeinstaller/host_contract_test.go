package nodeinstaller

import (
	"encoding/json"
	"fugue/internal/testkit"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestNodeUpdaterLocalPVDecommissionDecisionExecutesPathGuard(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not available")
	}
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not available")
	}
	script := Render("https://api.fugue.pro", "", "")
	prefix, _, ok := strings.Cut(script, "\ncase \"${1:-run-once}\" in")
	testkit.Requiref(t, ok, "node updater script missing command dispatch")
	tmpDir := t.TempDir()
	imagePath := filepath.Join(tmpDir, "fugue-vg.img")
	testkit.NoErr(t, os.WriteFile(imagePath, make([]byte, 1024), 0o600), "write LocalPV image fixture")
	inventoryPath := filepath.Join(tmpDir, "inventory.json")
	decisionPath := filepath.Join(tmpDir, "decision.json")
	inventory, err := json.Marshal(map[string]any{"inventory": map[string]any{"image_path": imagePath, "image_size_bytes": 1024, "loop_device": "/dev/loop-test", "loop_backing_file": imagePath, "lv_count": 0, "bound_pv_count": 0, "unsafe_reasons": []string{}, "safe_to_decommission": true}})
	testkit.NoErrf(t, err, "marshal LocalPV inventory fixture: %v", err)
	testkit.NoErr(t, os.WriteFile(inventoryPath, inventory, 0o600), "write LocalPV inventory fixture")
	harness := prefix + `
localpv_decommission_decision_json "${TEST_INVENTORY_PATH}" true false true "" "" "" >"${TEST_DECISION_PATH}"
python3 - "${TEST_DECISION_PATH}" <<'PY'
import json
import sys
with open(sys.argv[1], "r", encoding="utf-8") as fh:
    decision = json.load(fh)
if not decision.get("safe"):
    raise SystemExit(f"expected safe dry-run decision, got {decision}")
PY
`
	scriptPath := filepath.Join(tmpDir, "node-updater-localpv-decision-test.sh")
	testkit.NoErr(t, os.WriteFile(scriptPath, []byte(harness), 0o700), "write LocalPV decision harness")
	cmd := exec.Command("bash", scriptPath)
	cmd.Env = append(os.Environ(), "TEST_INVENTORY_PATH="+inventoryPath, "TEST_DECISION_PATH="+decisionPath)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("LocalPV decision harness failed: %v\n%s", err, output)
	}
}

func TestNodeUpdaterLocalPVInventoryLeavesBindingsToControlPlane(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not available")
	}
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not available")
	}
	script := Render("https://api.fugue.pro", "", "")
	prefix, _, ok := strings.Cut(script, "\ncase \"${1:-run-once}\" in")
	testkit.Requiref(t, ok, "node updater script missing command dispatch")
	tmpDir := t.TempDir()
	binDir := filepath.Join(tmpDir, "bin")
	testkit.NoErr(t, os.MkdirAll(binDir, 0o755), "create fake command directory")
	writeFakeNodeUpdaterCommand(t, binDir, "vgs", `#!/bin/sh
printf '%s\n' '{"report":[{"vg":[{"vg_name":"fugue-vg","vg_size":"8589934592","vg_free":"8589934592"}]}]}'
`)
	writeFakeNodeUpdaterCommand(t, binDir, "lvs", `#!/bin/sh
printf '%s\n' '{"report":[{"lv":[]}]}'
`)
	writeFakeNodeUpdaterCommand(t, binDir, "pvs", `#!/bin/sh
printf '%s\n' '{"report":[{"pv":[{"pv_name":"/dev/loop-test","vg_name":"fugue-vg","pv_size":"8589934592","pv_free":"8589934592"}]}]}'
`)
	writeFakeNodeUpdaterCommand(t, binDir, "losetup", `#!/bin/sh
printf '{"loopdevices":[{"name":"/dev/loop-test","back-file":"%s"}]}\n' "${TEST_IMAGE_PATH}"
`)
	writeFakeNodeUpdaterCommand(t, binDir, "kubectl", `#!/bin/sh
case "${1:-} ${2:-}" in
  "get node")
    printf '%s\n' '{"metadata":{"labels":{"node-role.kubernetes.io/worker":"true"}}}'
    ;;
  "get pv")
    cat <<'JSON'
{"items":[
  {"metadata":{"name":"pv-hostpath"},"spec":{"storageClassName":"fugue-local-rwo","hostPath":{"path":"/var/lib/rancher/k3s/storage/pv-hostpath"},"claimRef":{"namespace":"apps","name":"hostpath-pvc"},"nodeAffinity":{"required":{"nodeSelectorTerms":[{"matchExpressions":[{"key":"kubernetes.io/hostname","operator":"In","values":["fortedrape8"]}]}]}}},"status":{"phase":"Bound"}},
  {"metadata":{"name":"pv-lvm"},"spec":{"storageClassName":"fugue-workspace-rwo","csi":{"driver":"local.csi.openebs.io","volumeHandle":"pv-lvm","volumeAttributes":{"openebs.io/volgroup":"fugue-vg"}},"claimRef":{"namespace":"apps","name":"lvm-pvc"},"nodeAffinity":{"required":{"nodeSelectorTerms":[{"matchExpressions":[{"key":"openebs.io/nodename","operator":"In","values":["fortedrape8"]}]}]}}},"status":{"phase":"Bound"}},
  {"metadata":{"name":"pv-other-vg"},"spec":{"csi":{"driver":"local.csi.openebs.io","volumeAttributes":{"openebs.io/volgroup":"other-vg"}},"claimRef":{"namespace":"apps","name":"other-vg-pvc"},"nodeAffinity":{"required":{"nodeSelectorTerms":[{"matchExpressions":[{"key":"openebs.io/nodename","operator":"In","values":["fortedrape8"]}]}]}}},"status":{"phase":"Bound"}},
  {"metadata":{"name":"pv-other-node"},"spec":{"csi":{"driver":"local.csi.openebs.io","volumeAttributes":{"openebs.io/volgroup":"fugue-vg"}},"claimRef":{"namespace":"apps","name":"other-node-pvc"},"nodeAffinity":{"required":{"nodeSelectorTerms":[{"matchExpressions":[{"key":"openebs.io/nodename","operator":"In","values":["worker-2"]}]}]}}},"status":{"phase":"Bound"}},
  {"metadata":{"name":"pv-ambiguous-notin"},"spec":{"csi":{"driver":"local.csi.openebs.io","volumeAttributes":{}},"claimRef":{"namespace":"apps","name":"ambiguous-pvc"},"nodeAffinity":{"required":{"nodeSelectorTerms":[{"matchExpressions":[{"key":"openebs.io/nodename","operator":"NotIn","values":["worker-2"]}]}]}}},"status":{"phase":"Bound"}},
  {"metadata":{"name":"pv-excludes-current"},"spec":{"csi":{"driver":"local.csi.openebs.io","volumeAttributes":{}},"claimRef":{"namespace":"apps","name":"excluded-pvc"},"nodeAffinity":{"required":{"nodeSelectorTerms":[{"matchExpressions":[{"key":"openebs.io/nodename","operator":"NotIn","values":["fortedrape8"]}]}]}}},"status":{"phase":"Bound"}},
  {"metadata":{"name":"pv-multi-term"},"spec":{"csi":{"driver":"local.csi.openebs.io","volumeAttributes":{"openebs.io/volgroup":"fugue-vg"}},"claimRef":{"namespace":"apps","name":"multi-pvc"},"nodeAffinity":{"required":{"nodeSelectorTerms":[{"matchExpressions":[{"key":"openebs.io/nodename","operator":"In","values":["worker-2"]}]},{"matchFields":[{"key":"metadata.name","operator":"In","values":["fortedrape8"]}]}]}}},"status":{"phase":"Bound"}},
  {"metadata":{"name":"pv-unbound"},"spec":{"csi":{"driver":"local.csi.openebs.io","volumeAttributes":{"openebs.io/volgroup":"fugue-vg"}},"claimRef":{"namespace":"apps","name":"unbound-pvc"},"nodeAffinity":{"required":{"nodeSelectorTerms":[{"matchExpressions":[{"key":"openebs.io/nodename","operator":"In","values":["fortedrape8"]}]}]}}},"status":{"phase":"Available"}}
]}
JSON
    ;;
  "get pvc")
    printf '%s\n' '{"items":[{"metadata":{"namespace":"apps","name":"lvm-pvc"},"spec":{"volumeName":"pv-lvm"}}]}'
    ;;
  *)
    exit 1
    ;;
esac
`)
	imagePath := filepath.Join(tmpDir, "fugue-vg.img")
	testkit.NoErr(t, os.WriteFile(imagePath, make([]byte, 1024), 0o600), "write LocalPV image fixture")
	outputPath := filepath.Join(tmpDir, "inventory.json")
	harness := prefix + `
localpv_inventory_json >"${TEST_OUTPUT_PATH}"
`
	scriptPath := filepath.Join(tmpDir, "node-updater-localpv-inventory-test.sh")
	testkit.NoErr(t, os.WriteFile(scriptPath, []byte(harness), 0o700), "write LocalPV inventory harness")
	cmd := exec.Command("bash", scriptPath)
	cmd.Env = append(os.Environ(), "PATH="+binDir+":"+os.Getenv("PATH"), "TEST_IMAGE_PATH="+imagePath, "TEST_OUTPUT_PATH="+outputPath, "FUGUE_LOCALPV_IMAGE_PATH="+imagePath, "FUGUE_NODE_UPDATER_CLUSTER_NODE_NAME=fortedrape8")
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("LocalPV inventory harness failed: %v\n%s", err, output)
	}
	raw, err := os.ReadFile(outputPath)
	testkit.NoErrf(t, err, "read LocalPV inventory output: %v", err)
	var report struct {
		Inventory struct {
			BoundPVCount       int      `json:"bound_pv_count"`
			BoundPVCRefs       []string `json:"bound_pvc_refs"`
			SafeToDecommission bool     `json:"safe_to_decommission"`
			UnsafeReasons      []string `json:"unsafe_reasons"`
		} `json:"inventory"`
	}
	if err := json.Unmarshal(raw, &report); err != nil {
		t.Fatalf("decode LocalPV inventory output: %v\n%s", err, raw)
	}
	testkit.Requiref(t, !(report.Inventory.BoundPVCount != -1 || len(report.Inventory.BoundPVCRefs) != 0 || report.Inventory.SafeToDecommission || !containsNodeUpdaterTestString(report.Inventory.UnsafeReasons, "bound_pv_count_unknown")), "agent invented ownership without control-plane evidence: %+v", report.Inventory)
}

func TestNodeUpdaterK3sConfigReconcileRefreshesNodePolicyLabelsAndTaints(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not available")
	}
	script := Render("https://api.fugue.pro", "", "")
	prefix, _, ok := strings.Cut(script, "\ncase \"${1:-run-once}\" in")
	testkit.Requiref(t, ok, "node updater script missing command dispatch")
	harness := prefix + `
tmpdir="$(mktemp -d)"
FUGUE_NODE_UPDATER_K3S_CONFIG_FILE="${tmpdir}/config.yaml"
FUGUE_NODE_UPDATER_DESIRED_STATE_FILE="${tmpdir}/desired-state.json"
FUGUE_NODE_UPDATER_EDGE_NODE_ENV_FILE="${tmpdir}/edge-node.env"
FUGUE_DISCOVERY_K3S_SERVER="https://cp.example:6443"
detect_public_ip() {
  printf '%s' '203.0.113.10'
}
mkdir() {
  local args=()
  local arg=""
  for arg in "$@"; do
    case "${arg}" in
      /etc/rancher/k3s) arg="${tmpdir}/etc/rancher/k3s" ;;
      /etc/fugue) arg="${tmpdir}/etc/fugue" ;;
    esac
    args+=("${arg}")
  done
  command mkdir "${args[@]}"
}
cat >"${FUGUE_NODE_UPDATER_K3S_CONFIG_FILE}" <<'YAML'
server: "https://cp.example:6443"
node-external-ip: "100.64.0.13"
flannel-iface: "tailscale0"
node-label:
  - "fugue.io/machine-id=machine_edge"
  - "fugue.io/machine-scope=tenant-runtime"
  - "fugue.io/node-key-id=nodekey_edge"
  - "fugue.io/node-mode=managed-owned"
  - "fugue.io/role.app-runtime=true"
  - "fugue.io/role.edge=true"
  - "fugue.io/runtime-id=runtime_edge"
  - "fugue.io/tenant-id=tenant_edge"
  - "fugue.io/location-country-code=us"
  - "fugue.io/public-ip=203.0.113.10"
node-taint:
  - "fugue.io/tenant=tenant_edge:NoSchedule"
YAML
cat >"${FUGUE_NODE_UPDATER_DESIRED_STATE_FILE}" <<'JSON'
{
  "desired_state": {
    "node_updater": {
      "node_key_id": "nodekey_edge",
      "machine_id": "machine_edge",
      "runtime_id": "runtime_edge",
      "tenant_id": "tenant_edge"
    },
    "node_policy": {
      "node_name": "edge-1",
      "runtime_id": "runtime_edge",
      "tenant_id": "tenant_edge",
      "machine_id": "machine_edge",
      "policy": {
        "allow_app_runtime": false,
        "allow_builds": false,
        "allow_shared_pool": false,
        "allow_edge": true,
        "lightweight_edge": true,
        "allow_dns": false,
        "allow_internal_maintenance": false,
        "dedicated_mode": "edge",
        "node_mode": "managed-owned",
        "node_health": "ready",
        "desired_control_plane_role": "none"
      },
      "labels": {
        "fugue.io/machine-id": "machine_edge",
        "fugue.io/machine-scope": "tenant-runtime",
        "fugue.io/node-key-id": "nodekey_edge",
        "fugue.io/node-mode": "managed-owned",
        "fugue.io/role.app-runtime": "true",
        "fugue.io/role.edge": "true",
        "fugue.io/runtime-id": "runtime_edge",
        "fugue.io/tenant-id": "tenant_edge"
      }
    },
    "edge_credential": {
      "edge_id": "edge-1",
      "edge_group_id": "edge-group-country-us",
      "workload_mode": "dynamic",
      "country": "us",
      "region": "north-america",
      "public_ipv4": "203.0.113.10",
      "token": "fugue_edge_test_secret",
      "desired_state_url": "https://api.fugue.pro/v1/edge/nodes/edge-1/desired-state"
      }
  }
}
JSON
if ! reconcile_k3s_config; then
  echo "first reconcile should report a write"
  exit 1
fi
if ! reconcile_node_policy_k3s_config; then
  echo "registration metadata was not updated"
  exit 1
fi
if ! reconcile_edge_node_env; then
  echo "edge credential reconcile should report a write"
  exit 1
fi
if grep -q 'fugue.io/role.app-runtime=true' "${FUGUE_NODE_UPDATER_K3S_CONFIG_FILE}"; then
  echo "stale app-runtime label was not removed"
  cat "${FUGUE_NODE_UPDATER_K3S_CONFIG_FILE}"
  exit 1
fi
grep -q 'node-external-ip: "203.0.113.10"' "${FUGUE_NODE_UPDATER_K3S_CONFIG_FILE}"
if grep -q '^flannel-iface:' "${FUGUE_NODE_UPDATER_K3S_CONFIG_FILE}"; then
  echo "stale flannel iface was not removed"
  cat "${FUGUE_NODE_UPDATER_K3S_CONFIG_FILE}"
  exit 1
fi
grep -q 'fugue.io/role.edge=true' "${FUGUE_NODE_UPDATER_K3S_CONFIG_FILE}"
grep -q 'fugue.io/edge-workload=dynamic' "${FUGUE_NODE_UPDATER_K3S_CONFIG_FILE}"
grep -q 'fugue.io/edge-group-id=edge-group-country-us' "${FUGUE_NODE_UPDATER_K3S_CONFIG_FILE}"
grep -q 'fugue.io/edge-location-status=ready' "${FUGUE_NODE_UPDATER_K3S_CONFIG_FILE}"
grep -q 'fugue.io/dedicated=edge:NoSchedule' "${FUGUE_NODE_UPDATER_K3S_CONFIG_FILE}"
grep -q 'fugue.io/lightweight-edge=true' "${FUGUE_NODE_UPDATER_K3S_CONFIG_FILE}"
grep -q 'fugue.io/tenant=tenant_edge:NoSchedule' "${FUGUE_NODE_UPDATER_K3S_CONFIG_FILE}"
grep -q "FUGUE_EDGE_NODE_ID=edge-1" "${FUGUE_NODE_UPDATER_EDGE_NODE_ENV_FILE}"
grep -q "FUGUE_EDGE_GROUP_ID=edge-group-country-us" "${FUGUE_NODE_UPDATER_EDGE_NODE_ENV_FILE}"
grep -q "FUGUE_EDGE_NODE_TOKEN=fugue_edge_test_secret" "${FUGUE_NODE_UPDATER_EDGE_NODE_ENV_FILE}"
grep -q "FUGUE_EDGE_DESIRED_STATE_URL=https://api.fugue.pro/v1/edge/nodes/edge-1/desired-state" "${FUGUE_NODE_UPDATER_EDGE_NODE_ENV_FILE}"
if [ "$(stat -c '%a' "${FUGUE_NODE_UPDATER_EDGE_NODE_ENV_FILE}" 2>/dev/null || stat -f '%Lp' "${FUGUE_NODE_UPDATER_EDGE_NODE_ENV_FILE}")" != "600" ]; then
  echo "edge node env file is not 0600"
  ls -l "${FUGUE_NODE_UPDATER_EDGE_NODE_ENV_FILE}"
  exit 1
fi
if reconcile_k3s_config || reconcile_node_policy_k3s_config; then
  echo "second reconcile should not report a write"
  exit 1
fi
`
	scriptPath := filepath.Join(t.TempDir(), "node-updater-policy-reconcile-test.sh")
	testkit.NoErr(t, os.WriteFile(scriptPath, []byte(harness), 0o700), "write node updater policy reconcile harness")
	cmd := exec.Command("bash", scriptPath)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("node updater policy reconcile harness failed: %v\n%s", err, output)
	}
}

func TestNodeUpdaterK3sConfigKeepsLegacyDNSEdgeStatic(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not available")
	}
	script := Render("https://api.fugue.pro", "", "")
	prefix, _, ok := strings.Cut(script, "\ncase \"${1:-run-once}\" in")
	testkit.Requiref(t, ok, "node updater script missing command dispatch")
	harness := prefix + `
tmpdir="$(mktemp -d)"
FUGUE_NODE_UPDATER_K3S_CONFIG_FILE="${tmpdir}/config.yaml"
FUGUE_NODE_UPDATER_DESIRED_STATE_FILE="${tmpdir}/desired-state.json"
FUGUE_DISCOVERY_K3S_SERVER="https://cp.example:6443"
mkdir() {
  local args=()
  local arg=""
  for arg in "$@"; do
    case "${arg}" in
      /etc/rancher/k3s) arg="${tmpdir}/etc/rancher/k3s" ;;
      /etc/fugue) arg="${tmpdir}/etc/fugue" ;;
    esac
    args+=("${arg}")
  done
  command mkdir "${args[@]}"
}
cat >"${FUGUE_NODE_UPDATER_K3S_CONFIG_FILE}" <<'YAML'
server: "https://cp.example:6443"
node-external-ip: "15.204.94.71"
node-label:
  - "fugue.io/role.edge=true"
  - "fugue.io/role.dns=true"
  - "fugue.io/location-country-code=us"
  - "fugue.io/public-ip=15.204.94.71"
node-taint:
  - "fugue.io/tenant=tenant_edge:NoSchedule"
YAML
cat >"${FUGUE_NODE_UPDATER_DESIRED_STATE_FILE}" <<'JSON'
{
  "desired_state": {
    "node_updater": {
      "node_key_id": "nodekey_edge",
      "machine_id": "machine_edge",
      "runtime_id": "runtime_edge",
      "tenant_id": "tenant_edge"
    },
    "node_policy": {
      "node_name": "vps-591f4447",
      "runtime_id": "runtime_edge",
      "tenant_id": "tenant_edge",
      "machine_id": "machine_edge",
      "policy": {
        "allow_app_runtime": true,
        "allow_builds": false,
        "allow_shared_pool": false,
        "allow_edge": true,
        "allow_dns": true,
        "allow_internal_maintenance": false,
        "dedicated_mode": "none",
        "node_mode": "managed-owned",
        "node_health": "ready",
        "desired_control_plane_role": "none"
      },
      "labels": {
        "fugue.io/machine-id": "machine_edge",
        "fugue.io/machine-scope": "tenant-runtime",
        "fugue.io/node-key-id": "nodekey_edge",
        "fugue.io/node-mode": "managed-owned",
        "fugue.io/role.app-runtime": "true",
        "fugue.io/role.edge": "true",
        "fugue.io/role.dns": "true",
        "fugue.io/runtime-id": "runtime_edge",
        "fugue.io/tenant-id": "tenant_edge",
        "fugue.io/location-country-code": "us",
        "fugue.io/public-ip": "15.204.94.71"
      }
    },
    "edge_credential": {
      "edge_id": "vps-591f4447",
      "edge_group_id": "edge-group-country-us",
      "workload_mode": "dynamic",
      "country": "us",
      "public_ipv4": "15.204.94.71",
      "token": "fugue_edge_test_secret",
      "desired_state_url": "https://api.fugue.pro/v1/edge/nodes/vps-591f4447/desired-state"
    }
  }
}
JSON
if reconcile_k3s_config; then
  echo "registration-only changes must not request a K3s reload"
  exit 1
fi
if ! reconcile_node_policy_k3s_config; then
  echo "legacy DNS edge registration should report a write"
  exit 1
fi
grep -q 'fugue.io/role.edge=true' "${FUGUE_NODE_UPDATER_K3S_CONFIG_FILE}"
grep -q 'fugue.io/role.dns=true' "${FUGUE_NODE_UPDATER_K3S_CONFIG_FILE}"
grep -q 'fugue.io/edge-workload=static' "${FUGUE_NODE_UPDATER_K3S_CONFIG_FILE}"
if grep -q 'fugue.io/edge-workload=dynamic' "${FUGUE_NODE_UPDATER_K3S_CONFIG_FILE}"; then
  echo "legacy DNS edge was incorrectly rendered as dynamic"
  cat "${FUGUE_NODE_UPDATER_K3S_CONFIG_FILE}"
  exit 1
fi
for dns in true false; do
  python3 - "${FUGUE_NODE_UPDATER_DESIRED_STATE_FILE}" "$dns" <<'PY'
import json, sys
path = sys.argv[1]
with open(path) as stream:
    doc = json.load(stream)
policy = doc["desired_state"]["node_policy"]["policy"]
policy.update(allow_edge=False, allow_dns=sys.argv[2] == "true")
with open(path, "w") as stream:
    json.dump(doc, stream)
PY
  if reconcile_k3s_config; then echo "role removal requested a reload"; exit 1; fi
  reconcile_node_policy_k3s_config
  if grep -Eq 'fugue.io/(role.edge|lightweight-edge)=' "${FUGUE_NODE_UPDATER_K3S_CONFIG_FILE}"; then
    echo "registration retained the disabled Edge"; exit 1
  fi
  if [ "$dns" = true ]; then
    grep -q 'fugue.io/role.dns=true' "${FUGUE_NODE_UPDATER_K3S_CONFIG_FILE}"
    grep -q 'fugue.io/edge-group-id=' "${FUGUE_NODE_UPDATER_K3S_CONFIG_FILE}"
  elif grep -Eq 'fugue.io/(role.dns|edge-group-id|edge-workload)=' "${FUGUE_NODE_UPDATER_K3S_CONFIG_FILE}"; then
    echo "registration retained a disabled data plane"; exit 1
  fi
done
`
	scriptPath := filepath.Join(t.TempDir(), "node-updater-legacy-dns-edge-static-test.sh")
	testkit.NoErr(t, os.WriteFile(scriptPath, []byte(harness), 0o700), "write node updater legacy DNS edge harness")
	cmd := exec.Command("bash", scriptPath)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("node updater legacy DNS edge harness failed: %v\n%s", err, output)
	}
}

func TestNodeUpdaterK3sConfigReconcileOnlyReportsRealChanges(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not available")
	}
	script := Render("https://api.fugue.pro", "", "")
	prefix, _, ok := strings.Cut(script, "\ncase \"${1:-run-once}\" in")
	testkit.Requiref(t, ok, "node updater script missing command dispatch")
	harness := prefix + `
tmpdir="$(mktemp -d)"
FUGUE_NODE_UPDATER_K3S_CONFIG_FILE="${tmpdir}/config.yaml"
FUGUE_DISCOVERY_K3S_SERVER="https://cp.example:6443"
FUGUE_DISCOVERY_K3S_FALLBACK_SERVERS=""
mkdir() {
  local args=()
  local arg=""
  for arg in "$@"; do
    case "${arg}" in
      /etc/rancher/k3s) arg="${tmpdir}/etc/rancher/k3s" ;;
      /etc/fugue) arg="${tmpdir}/etc/fugue" ;;
    esac
    args+=("${arg}")
  done
  command mkdir "${args[@]}"
}
if ! reconcile_k3s_config; then
  echo "first reconcile should report a write"
  exit 1
fi
if reconcile_k3s_config; then
  echo "second reconcile should not report a write"
  exit 1
fi
grep -q 'server: "https://cp.example:6443"' "${FUGUE_NODE_UPDATER_K3S_CONFIG_FILE}"
`
	scriptPath := filepath.Join(t.TempDir(), "node-updater-reconcile-test.sh")
	testkit.NoErr(t, os.WriteFile(scriptPath, []byte(harness), 0o700), "write node-updater reconcile harness")
	cmd := exec.Command("bash", scriptPath)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("node updater reconcile harness failed: %v\n%s", err, output)
	}
}

func containsNodeUpdaterTestString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

func writeFakeNodeUpdaterCommand(t *testing.T, dir, name, body string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o700); err != nil {
		t.Fatalf("write fake %s command: %v", name, err)
	}
}
