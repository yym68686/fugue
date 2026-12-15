package nodeinstaller

import (
	"encoding/json"
	"os/exec"
	"strings"
	"testing"
)

func TestAgentMemoryMaintenance(t *testing.T) {
	if out, err := exec.Command("python3", "-B", "agent_memory_test.py").CombinedOutput(); err != nil {
		t.Fatalf("agent budget: %v\n%s", err, out)
	}
	source := Render("https://api.example.test", "", "")
	if strings.Contains(source, "__FUGUE_AGENT_MEMORY") || !strings.Contains(source, agentMemoryPython) {
		t.Fatal("maintenance helper not embedded")
	}
	shell := exec.Command("bash", "-n")
	shell.Stdin = strings.NewReader(source)
	if out, err := shell.CombinedOutput(); err != nil {
		t.Fatalf("rendered updater syntax: %v\n%s", err, out)
	}
}

// Exercise the rendered task dispatcher with a synthetic systemd and procfs.
// Replace the entrypoint before execution so no host unit or path can be touched.
func TestAgentMemoryRenderedDelivery(t *testing.T) {
	source, _, found := strings.Cut(Render("https://api.example.test", "", ""), "case \"${1:-run-once}\" in")
	if !found || strings.Count(source, agentMemoryPython) != 1 {
		t.Fatal("expected a single embedded helper before the dispatcher")
	}
	setup := `
from agent_memory_test import AgentBudget, budget
fixture=AgentBudget()
fixture.setUp()
for name in ("PROC","BOOT","MEMINFO","DROPIN","systemctl","healthy"):
    globals()[name]=getattr(budget,name)
`
	helper := strings.Replace(agentMemoryPython, "if __name__ == \"__main__\":", setup+"\nif __name__ == \"__main__\":", 1)
	source = strings.Replace(source, agentMemoryPython, helper, 1)
	for _, mode := range []string{"preview", "applied", "stale"} {
		t.Run(mode, func(t *testing.T) {
			script := source + `
FUGUE_NODE_UPDATER_WORK_DIR="$1"
FUGUE_NODE_UPDATER_CLUSTER_NODE_NAME=edge-one
FUGUE_NODE_UPDATE_TASK_TYPE=reconcile-k3s-agent-memory
flock(){ return 0; }
repair_guard(){ touch "$FUGUE_NODE_UPDATER_WORK_DIR/guard"; }
record_node_guardian_wal(){ :; }
repair_record_success(){ :; }
repair_record_failure(){ :; }
FUGUE_NODE_UPDATE_TASK_DRY_RUN=false
FUGUE_NODE_UPDATE_TASK_ALLOW_RESTART=true
FUGUE_NODE_UPDATE_TASK_POLICY_JSON='{"schema":"fugue.k3s-agent-memory/v1","node":"edge-one","boot_id":"00000000-1111-2222-3333-444444444444","invocation_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","previous":"absent","memory_mib":160,"gogc":40}'
case "$2" in
 preview)
 FUGUE_NODE_UPDATE_TASK_DRY_RUN=true
 FUGUE_NODE_UPDATE_TASK_ALLOW_RESTART=false
 FUGUE_NODE_UPDATE_TASK_POLICY_JSON='{"schema":"fugue.k3s-agent-memory/v1","node":"edge-one","observe":true,"memory_mib":160,"gogc":40}' ;;
 stale) FUGUE_NODE_UPDATE_TASK_POLICY_JSON="${FUGUE_NODE_UPDATE_TASK_POLICY_JSON/1111/9999}" ;;
esac
if run_task; then
 if [[ "$2" = applied ]]; then test -e "$1/guard"; else test ! -e "$1/guard"; fi
 echo "$FUGUE_NODE_UPDATE_TASK_RESULT_MESSAGE"
else
 [[ "$2" = stale && ! -e "$1/guard" ]] || exit 1
 echo '{"state":"stale"}'
fi
`
			cmd := exec.Command("bash", "-s", "--", t.TempDir(), mode)
			cmd.Stdin = strings.NewReader(script)
			out, err := cmd.CombinedOutput()
			var result struct {
				State     string
				Restarted bool
				RSS       int `json:"process_rss_mib"`
			}
			if err != nil || json.Unmarshal(out, &result) != nil || result.State != mode || result.Restarted != (mode == "applied") || mode != "stale" && result.RSS != 100 {
				t.Fatalf("rendered %s: %v %s", mode, err, out)
			}
		})
	}
}
