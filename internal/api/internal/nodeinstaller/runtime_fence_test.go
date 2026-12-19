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
	boot := filepath.Join(dir, "boot")
	if err := os.WriteFile(boot, []byte("11111111-1111-1111-1111-111111111111\n"), 0600); err != nil {
		t.Fatal(err)
	}
	prefix = strings.ReplaceAll(prefix, "/proc/sys/kernel/random/boot_id", boot)
	harness := prefix + `
api_form() {
  case "$*" in
    *"/v1/node-updater/heartbeat"*"capabilities=heartbeat,standalone-host"*"fugue.io/host-boot-id=11111111-1111-1111-1111-111111111111,fugue.io/host-fence="*) echo "heartbeat" >&2 ;;
    *"/v1/node-updater/tasks?format=env&limit=1"*) echo "polled" >&2 ;;
    *) exit 29 ;;
  esac
}
reconcile_k3s_config() { exit 28; }
guarded_restart_k3s_agent_task() { exit 27; }
# Model the successful shared lock on Linux even where flock is unavailable.
flock() { return 0; }
edge_host_control() {
  [ "$1" = report-selection ] || exit 30
  if ( : <&8 ) 2>/dev/null; then echo "lease still held" >&2; return 1; fi
  echo "management free" >&2
}
run_once
FUGUE_NODE_UPDATE_TASK_TYPE=restart-k3s-agent
if run_task; then exit 26; fi
if reconcile_node_state; then exit 25; fi
if fugue_enter_cluster_execution; then exit 24; fi
`
	c := exec.Command("bash")
	c.Stdin = strings.NewReader(harness)
	if out, err := c.CombinedOutput(); err != nil || !strings.Contains(string(out), "heartbeat") || !strings.Contains(string(out), "polled") || !strings.Contains(string(out), "management free") {
		t.Fatalf("unexpected cluster action or missing heartbeat: %v %s", err, out)
	}
}

func TestMaintenancePollBindsWindowToAcknowledgedTask(t *testing.T) {
	prefix, _, ok := strings.Cut(Render("https://control.example.test", "", ""), "case \"${1:-run-once}\" in")
	if !ok {
		t.Fatal("missing updater entrypoint")
	}
	harness := prefix + `
calls=0
claims=0
finished=0
host_window_head=""
host_window_until=0
sleep() { calls=$((calls+1)); }
date() { if [ "$calls" -lt 4 ]; then echo 1900000000; else echo 1900000120; fi; }
api_form() {
  case "$calls" in
    0|2) echo "FUGUE_NODE_UPDATE_TASK_ID=t$calls"; echo 'FUGUE_NODE_UPDATE_TASK_TYPE=operate-edge-host' ;;
    1) echo 'FUGUE_NODE_UPDATE_TASK_ID=inventory'; echo 'FUGUE_NODE_UPDATE_TASK_TYPE=report-lvm-localpv-inventory' ;;
    3) : ;;
    4) exit 43 ;;
    5) echo 'FUGUE_NODE_UPDATE_TASK_ID=old'; echo 'FUGUE_NODE_UPDATE_TASK_TYPE=restart-k3s-agent' ;;
  esac
}
claim_task() { claims=$((claims+1)); }
clear_last_error() { :; }
post_task_heartbeat() { :; }
complete_task() { finished=$((finished+1)); }
reconcile_edge_host() {
  if [ "$calls" -eq 0 ]; then
    FUGUE_NODE_UPDATE_TASK_RESULT_MESSAGE='{"action":"maintain","head":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","result":{"until":1900000120}}'
  else
    [ "$host_window_head" = aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa ] && [ "$finished" -eq 1 ] || exit 32
    FUGUE_NODE_UPDATE_TASK_RESULT_MESSAGE='{"action":"observe"}'
  fi
}
poll_task standalone
poll_host_window
[ "$calls" -eq 4 ] && [ "$finished" -eq 2 ] && [ "$claims" -eq 2 ] || exit 31
calls=5
if poll_task standalone; then exit 33; fi
if poll_task maintenance; then exit 36; fi
[ "$claims" -eq 2 ] || exit 34
calls=0
host_window_head=""
claim_task() { return 1; }
if poll_task standalone; then exit 35; fi
[ -z "$host_window_head" ] && [ "$finished" -eq 2 ]
`
	cmd := exec.Command("bash")
	cmd.Stdin = strings.NewReader(harness)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("maintenance window claimed an ineligible task, replayed work or failed to expire: %v %s", err, output)
	}
}

func TestFenceRebootRequiresAcknowledgementAndMatchingLiveRecord(t *testing.T) {
	dir := t.TempDir()
	prefix, _, ok := strings.Cut(Render("https://control.example.test", "", ""), "case \"${1:-run-once}\" in")
	if !ok {
		t.Fatal("missing updater entrypoint")
	}
	prefix = strings.ReplaceAll(prefix, "/var/lib/fugue-host", dir)
	prefix = strings.ReplaceAll(prefix, "/proc/sys/kernel/random/boot_id", filepath.Join(dir, "boot"))
	cmd := exec.Command("bash")
	cmd.Dir = dir
	cmd.Stdin = strings.NewReader(prefix + `
boot=11111111-1111-1111-1111-111111111111
echo "$boot" >boot
echo armed >cluster.fenced
hash="$(sha256sum cluster.fenced)"
hash="${hash%% *}"
reboots=0
host_window_until=1900000000
systemctl() {
  [ "$*" = "reboot --no-block" ] && [ "$host_window_until" -eq 0 ] || exit 82
  reboots=$((reboots+1))
}
api_form() {
  if [ -n "$pending" ]; then
    echo "FUGUE_NODE_UPDATE_TASK_ID=task"
    echo 'FUGUE_NODE_UPDATE_TASK_TYPE=operate-edge-host'
  fi
}
claim_task() { :; }
clear_last_error() { :; }
record_last_error() { :; }
complete_task() { [ "$ack" = yes ]; }
post_task_heartbeat() { [ "$reported" = yes ]; }
reconcile_edge_host() {
  FUGUE_NODE_UPDATE_TASK_RESULT_MESSAGE="{\"action\":\"fence-cluster\",\"boot\":\"$boot\",\"result\":{\"state\":\"fenced\",\"previous_boot\":\"$boot\",\"fence\":\"$hash\"}}"
}
pending=yes
ack=no
reported=yes
if poll_task maintenance; then exit 83; fi
ack=yes
reported=no
if poll_task maintenance; then exit 84; fi
reported=yes
echo replaced >cluster.fenced
if poll_task maintenance; then exit 85; fi
echo armed >cluster.fenced
echo other >boot
if poll_task maintenance; then exit 86; fi
echo "$boot" >boot
[ "$reboots" -eq 0 ] || exit 87
poll_task maintenance || exit 88
pending=""
poll_task standalone || exit 89
[ "$reboots" -eq 1 ] || exit 90
`)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("reboot must follow one acknowledged fence and matching heartbeats: %v %s", err, out)
	}
}
