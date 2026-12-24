// Package nodeinstaller renders the node join and updater scripts delivered by the API.
package nodeinstaller

import (
	_ "embed"
	"encoding/json"
	"strconv"
	"strings"

	"fugue/internal/hostenrollment"
	localpvhost "fugue/internal/localpvsafety/host"
	"fugue/internal/nodehostpolicy"
	"fugue/internal/noderesourcepolicy"
)

const Version = noderesourcepolicy.UpdaterVersion

//go:embed runtime_fence.sh
var runtimeFence string

//go:embed storage_capacity_observer.py
var storageObserver string

//go:embed node_storage.py
var storageExecutor string

//go:embed node_storage_account.py
var accountStorageExecutor string

//go:embed node_storage_root.py
var rootStorageExecutor string

//go:embed legacy_retirement.py
var legacyRetirement string

// Share the device, mount, and quotactl readers. The pilot quota writer
// must never execute on a shared node.
func nodeStoragePython() string {
	linux, _, ok := strings.Cut(storageObserver, "def inventory_projects(")
	if !ok {
		panic("missing storage reader boundary")
	}
	return linux + "\n" + accountStorageExecutor + "\n" + rootStorageExecutor + "\n" + legacyRetirement + "\n" + storageExecutor
}

//go:embed updater.sh
var updaterShell string

//go:embed join.sh
var joinShell string

//go:embed edge_host.py
var edgeHostPython string

//go:embed edge_host_exit.py
var edgeExitPython string

//go:embed edge_host_fence.py
var edgeFencePython string

//go:embed edge_host_operation.py
var edgeOperationPython string

//go:embed agent_memory.py
var agentMemoryPython string

//go:embed node_dns_probe.py
var nodeDNSProbePython string

func RenderJoin(apiBase, discoveryEnvPython string) string {
	script := strings.ReplaceAll(joinShell, "__FUGUE_JOIN_API_BASE__", strconv.Quote(apiBase))
	script = strings.ReplaceAll(script, "__FUGUE_RUNTIME_FENCE__", runtimeFence)
	script = strings.ReplaceAll(script, "__FUGUE_DISCOVERY_ENV_PYTHON__", discoveryEnvPython)
	script = strings.ReplaceAll(script, "__FUGUE_POD_CAPACITY_UID_PYTHON__", PodCapacityUIDPython())
	return strings.ReplaceAll(script, "__FUGUE_HOST_MEMORY_SAFETY_LIBRARY__", nodehostpolicy.MemorySafetyShell())
}

func Render(apiBase, discoveryEnvPython, resourcePolicyPython string) string {
	dnsProbe, _ := json.Marshal(nodeDNSProbePython)
	managers, err := hostenrollment.FenceManagers()
	issuer := hostenrollment.Issuer()
	if err != nil {
		issuer = ""
		managers = map[string]string{}
	}
	pins, _ := json.Marshal(managers)
	host := "FENCE_MANAGERS = " + string(pins) + "\n" + strings.ReplaceAll(edgeHostPython, "__ISSUER_SPKI__", issuer)
	return strings.NewReplacer(
		"__FUGUE_API_BASE__", apiBase,
		"__FUGUE_NODE_STORAGE_PYTHON__", nodeStoragePython(),
		"__FUGUE_RUNTIME_FENCE__", runtimeFence,
		"__FUGUE_EDGE_HOST_PYTHON__", edgeExitPython+"\n"+edgeFencePython+"\n"+edgeOperationPython+"\n"+host,
		"__FUGUE_AGENT_MEMORY_PYTHON__", agentMemoryPython,
		"__FUGUE_DISCOVERY_ENV_PYTHON__", discoveryEnvPython,
		"__FUGUE_NODE_UPDATER_SCRIPT_VERSION__", Version,
		"__FUGUE_LOCALPV_EXPAND_PYTHON__", localPVExpandPython,
		"__FUGUE_NODE_DNS_PROBE_PYTHON__", string(dnsProbe),
		"__FUGUE_NODE_RESOURCE_POLICY_PYTHON__", resourcePolicyPython,
		"__FUGUE_HOST_MEMORY_SAFETY_LIBRARY__", nodehostpolicy.MemorySafetyShell(),
		"__FUGUE_POD_CAPACITY_LIBRARY__", podCapacityShellLibrary(),
		"__FUGUE_HOST_JOURNALD_POLICY_LIBRARY__", nodehostpolicy.JournaldShell(),
		"__FUGUE_LOCALPV_UNIT_LIBRARY__", localpvhost.BootUnitShellLibrary(),
		"__FUGUE_K3S_UPGRADE_LIBRARY__", guardedK3SUpgradeShell,
	).Replace(updaterShell)
}
