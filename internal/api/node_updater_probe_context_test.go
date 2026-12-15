package api

import (
	"fugue/internal/testkit"
	"os/exec"
	"strings"
	"testing"
)

func TestNodeUpdaterCRIStatusRequiresExplicitRuntimeEvidence(t *testing.T) {
	var server Server
	script := server.nodeUpdaterInstallScript("https://api.invalid")
	const start = "def observe_cri_status():"
	_, tail, found := strings.Cut(script, start)
	testkit.Require(t, found, "missing CRI status observer")
	source, _, found := strings.Cut(tail, "\nif cluster_diagnostics:")
	testkit.Require(t, found, "missing CRI status observer boundary")
	harness := `
import json
import subprocess
from types import SimpleNamespace

shutil = SimpleNamespace(which=lambda _: True)
def check(name, category, status, detail, expected, hard=False, repair_action="", evidence=None):
    assert name == "pod_sandbox_creation" and category == "cri"
    return status, hard, repair_action, evidence or {}
def command_env():
    return {}
` + start + source + `
def check_case(response, exit_code, outcome, hard=False, hint="", timeout=False):
    calls = []
    def run(argv, **kwargs):
        calls.append(argv)
        assert kwargs["timeout"] == 5 and kwargs["capture_output"] is True
        if timeout:
            raise subprocess.TimeoutExpired(argv, 5)
        return SimpleNamespace(stdout=response, stderr="must not affect status JSON", returncode=exit_code)
    subprocess.run = run
    actual = observe_cri_status()
    assert calls == [["crictl", "info", "--quiet"]], calls
    assert actual == (outcome, hard, hint, {"observation_state": "not_observed"} if outcome == "warning" else {}), actual

def status(*entries):
    return json.dumps({"status": {"conditions": [
        {"type": name, "status": ready} for name, ready in entries
    ]}})

ready = status(("NetworkReady", True), ("RuntimeReady", True))
check_case(ready, 0, "pass")
check_case(status(("RuntimeReady", False), ("NetworkReady", True)), 0, "fail", True, "restart-k3s-agent")
check_case(status(("RuntimeReady", True), ("NetworkReady", False)), 0, "fail", True)
check_case(ready, 1, "warning")
check_case("", 0, "warning", timeout=True)
check_case("not JSON", 0, "warning")
check_case(status(("RuntimeReady", True)), 0, "warning")
check_case(status(("RuntimeReady", "true"), ("NetworkReady", True)), 0, "warning")
check_case(status(("RuntimeReady", False), ("RuntimeReady", True), ("NetworkReady", True)), 0, "warning")
`
	if out, err := exec.Command("python3", "-c", harness).CombinedOutput(); err != nil {
		t.Fatalf("release-installed CRI status observer: %v\n%s", err, out)
	}
}

func TestNodeUpdaterProbesOnlyUntilFirstEligibleSandboxWithService(t *testing.T) {
	var server Server
	script := server.nodeUpdaterInstallScript("https://api.invalid")
	between := func(start, end string) string {
		t.Helper()
		_, tail, ok := strings.Cut(script, "\n"+start)
		testkit.Requiref(t, ok, "missing start boundary %q", start)
		body, _, ok := strings.Cut(tail, "\n"+end)
		testkit.Requiref(t, ok, "missing end boundary %q", end)
		return start + body + "\n"
	}
	source := between("def cni_netns_path(", "def pod_netns_run(") +
		between("def pod_context_probe_eligible(", "if cluster_diagnostics and diagnostic_headroom():")
	harness := `
import json
from types import SimpleNamespace

shutil = SimpleNamespace(which=lambda _cmd: True)
os = SimpleNamespace(path=SimpleNamespace(exists=lambda path: path == "/proc/123/ns/net"))

` + source + `

def run_case(ids, services, expected_inspected, expected_selected, expected_service, expected_reason="", limit=30):
    inspected = []
    invoked = []
    def capture(cmd, timeout):
        assert timeout == 5
        if cmd == ["crictl", "pods", "--state", "Ready", "--quiet"]:
            return True, "\n".join(ids)
        assert cmd[:2] == ["crictl", "inspectp"]
        sandbox = cmd[2]
        inspected.append(sandbox)
        if sandbox == "gone":
            return False, "sandbox disappeared"
        result = {"pid": 123, "config": {
            "metadata": {"namespace": sandbox, "name": sandbox},
            "labels": {"app.kubernetes.io/component": "edge-control" if sandbox == "control" else "app"},
            "dns_config": {"servers": ["10.43.0.10"]},
        }, "cniResult": {"Interfaces": {"eth0": {"Sandbox": "/test/netns"}}}}
        return True, json.dumps({"info": result})
    def service(ctx):
        assert ctx["pod"] != "control"
        assert ctx["dns_servers"] == ["10.43.0.10"]
        invoked.append(ctx["pod"])
        return services.get(ctx["pod"]), "no service in " + ctx["namespace"]
    globals()["run_capture"] = capture
    globals()["first_same_namespace_service"] = service
    ctx, selected_service, reason = select_pod_probe_context(limit)
    assert inspected == expected_inspected, inspected
    assert invoked == [pod for pod in expected_inspected if pod not in ("control", "gone")], invoked
    assert (ctx["pod"] if ctx else None) == expected_selected
    assert selected_service == expected_service
    assert reason == expected_reason, reason

# The first eligible Service still wins, even if TCP cannot be checked there.
dns_only = {"tcp_backend_observed": False}
run_case(["control", "first", "winner", "later"], {"winner": dns_only, "later": {"tcp_backend_observed": True}},
         ["control", "first", "winner"], "winner", dns_only)
# No eligible Service: inspect the bounded list and use the original first valid namespace.
run_case(["gone", "first", "second", "later"], {"later": dns_only}, ["gone", "first", "second"],
         "first", None, "no service in first", limit=3)
# Excluded and gone sandboxes must not become a successful health observation.
run_case(["control"], {"control": dns_only}, ["control"], None, None)
run_case(["gone"], {}, ["gone"], None, None, "no Ready pod sandbox with CNI network namespace found: sandbox disappeared")

def assert_inventory_failure(message, unsupported=False):
    commands = []
    def capture(cmd, timeout):
        commands.append(cmd)
        assert timeout == 5
        if cmd == ["crictl", "pods", "--quiet"]:
            return False, "unfiltered listing failed"
        return False, message
    globals()["run_capture"] = capture
    ctx, service, reason = select_pod_probe_context()
    assert ctx is None and service is None
    assert commands == [["crictl", "pods", "--state", "Ready", "--quiet"]] + ([["crictl", "pods", "--quiet"]] if unsupported else [])
    assert reason == ("unfiltered listing failed" if unsupported else message)

assert_inventory_failure("Command '['crictl', 'pods', '--state', 'Ready', '--quiet']' timed out after 5 seconds")
assert_inventory_failure("unknown flag: --state", unsupported=True)
`
	if out, err := exec.Command("python3", "-c", harness).CombinedOutput(); err != nil {
		t.Fatalf("release-installed probe discovery: %v\n%s", err, out)
	}
}

func TestNodeUpdaterPeriodicDiagnosticsRespectHostHeadroom(t *testing.T) {
	var server Server
	script := server.nodeUpdaterInstallScript("https://api.invalid")
	_, body, found := strings.Cut(script, "python3 - <<'PY_NODE_DEEP_HEALTH'\n")
	testkit.Require(t, found, "missing deep health heartbeat")
	body, _, found = strings.Cut(body, "\nPY_NODE_DEEP_HEALTH")
	testkit.Require(t, found, "unterminated deep health heartbeat")
	harness := `
import io, json, os
from types import SimpleNamespace
from unittest.mock import patch
from contextlib import redirect_stdout

def heartbeat(mode, available):
    calls = []
    def read(path, *args, **kwargs):
        if path == "/proc/meminfo":
            return io.StringIO("MemTotal: 1048576 kB\nMemAvailable: %s kB\n" % available)
        raise FileNotFoundError(path)

    def run(argv, **kwargs):
        calls.append(argv)
        output = ""
        if "node" in argv:
            output = "node-one 192.0.2.0/24"
        if "info" in argv:
            output = '{"status":{"conditions":[{"type":"RuntimeReady","status":false}]}}'
        return SimpleNamespace(stdout=output, stderr="", returncode=0)

    env = {"FUGUE_HEARTBEAT_MODE": mode, "KUBECONFIG": "/fixture",
           "FUGUE_HEARTBEAT_K3S_SERVER": "https://192.0.2.1:6443", "FUGUE_HEARTBEAT_CLUSTER_NODE_NAME": "node-one"}
    stdout = io.StringIO()
    with patch.dict(os.environ, env, clear=True), patch("builtins.open", read), \
         patch("shutil.which", return_value=True), patch("subprocess.run", run), \
         patch("socket.create_connection"), patch("socket.getaddrinfo"), redirect_stdout(stdout):
        exec(program, {})
    checks = {v["name"]:v for v in json.loads(stdout.getvalue())["deep_health"]["checks"]}
    assert calls.count(["iptables-save"]) == 1, calls
    assert "memory_pressure" in checks and "k3s_agent_process" in checks
    return checks, [c for c in calls if c[0] in ("crictl","kubectl")]

for mode, available in [("reconcile-observe", 30000), ("post-task", 30000),
                        ("reconcile-observe", "unknown"), ("reconcile-observe", 2000000)]:
    checks, commands = heartbeat(mode, available)
    assert not commands, commands
    for key in ("node_lease_freshness", "pod_sandbox_creation", "pod_cidr_drift",
                "pod_dns_to_kube_dns_service", "same_namespace_service_tcp", "k3s_cluster_membership"):
        c = checks[key]
        assert c["status"] == "warning" and c["evidence"]["observation_state"] == "not_observed", c
        assert not c["hard_fail"] and not c["repair_action"], c

for mode, available in [("reconcile-observe", 400000), ("observe", 30000)]:
    checks, commands = heartbeat(mode, available)
    assert sum("get" in c and "node" in c for c in commands) == 1, commands
    assert checks["k3s_cluster_membership"]["status"] == "pass"
    assert checks["pod_sandbox_creation"]["hard_fail"]
    assert checks["pod_cidr_drift"]["hard_fail"]
    assert not any("svc" in c or "pod" in c for c in commands), commands
`
	cmd := exec.Command("python3", "-c", "import sys\nprogram=sys.stdin.read()\n"+harness)
	cmd.Stdin = strings.NewReader(body)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("rendered heartbeat: %v\n%s", err, out)
	}
}
