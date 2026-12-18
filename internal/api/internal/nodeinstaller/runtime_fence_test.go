package nodeinstaller

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// Exercise installed entrypoints with an isolated root and no real service.
func TestHostOwnershipSuppressesClusterExecution(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "cluster.fenced"), []byte("interrupted"), 0600); err != nil {
		t.Fatal(err)
	}
	rendered := Render("https://control.example.test", "", "")
	join := RenderJoin("https://control.example.test", "")
	for _, body := range []string{rendered, join} {
		if !strings.Contains(body, runtimeFence) || strings.Contains(body, "__FUGUE_RUNTIME_FENCE__") {
			t.Fatal("runtime fence missing from installed script")
		}
		syntax := exec.Command("bash", "-n")
		syntax.Stdin = strings.NewReader(body)
		if out, err := syntax.CombinedOutput(); err != nil {
			t.Fatalf("installer syntax: %s", out)
		}
	}
	prefix, _, found := strings.Cut(rendered, "case \"${1:-run-once}\" in")
	if !found {
		t.Fatal("missing entrypoint")
	}
	prefix = strings.ReplaceAll(prefix, "/var/lib/fugue-host", dir)
	harness := prefix + `
api_form() {
  case "$*" in
    *"/v1/node-updater/heartbeat"*"capabilities=heartbeat,standalone-host"*) echo "heartbeat" >&2 ;;
    *"/v1/node-updater/tasks?format=env&limit=1"*) echo "polled" >&2 ;;
    *) exit 29 ;;
  esac
}
reconcile_k3s_config() { exit 28; }
guarded_restart_k3s_agent_task() { exit 27; }
run_once
FUGUE_NODE_UPDATE_TASK_TYPE=restart-k3s-agent
if run_task; then exit 26; fi
if reconcile_node_state; then exit 25; fi
if fugue_enter_cluster_execution; then exit 24; fi
`
	c := exec.Command("bash")
	c.Stdin = strings.NewReader(harness)
	if out, err := c.CombinedOutput(); err != nil || !strings.Contains(string(out), "heartbeat") || !strings.Contains(string(out), "polled") {
		t.Fatalf("unexpected cluster action or missing heartbeat: %v %s", err, out)
	}
}
