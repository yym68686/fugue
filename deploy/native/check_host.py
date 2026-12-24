"""Runs in a credential-free pod with an empty scratch volume, no IP egress and no PVC."""
import hashlib
import json
import os
from pathlib import Path
import subprocess

EVENTS = "^Test(Event|StandaloneHostConfigRemovesClusterCaddyProxyProtocol|TrafficServingReportsOnlyDurablyAppliedAndProbedRelease|HostMixedFlowBudgets|HostPlatformCertificateScope|HostReadinessChecksListenerAndAuthorizedLeaf|ServiceGateway|UploadReleaseTracksFinalReadAndNotResponse|DelayedTransportReadCannotReleaseAnotherStream|EdgeFlowCancelGrantRace)"
CASES = {"TestEventPlaneLoopback", "TestEventQUICReturnsCreditWhileResponsesStayOpen",
         "TestEventSlowReadLeavesWorkerProgress", "TestEventRetireHostConnections",
         "TestEventHostWorker", "TestEventWorkerSocketLifetime", "TestEventHostHandoff",
         "TestStandaloneHostConfigRemovesClusterCaddyProxyProtocol",
         "TestTrafficServingReportsOnlyDurablyAppliedAndProbedRelease/host-enroll",
         "TestTrafficServingReportsOnlyDurablyAppliedAndProbedRelease/valid-host",
         "TestTrafficServingReportsOnlyDurablyAppliedAndProbedRelease/valid-host-full"}


def run(binary, flags, required, **extra):
    env = dict(os.environ, HOME=str(Path.cwd()), GOMAXPROCS="2", **extra)
    cmd = ["go", "tool", "test2json", "-p", binary, "./" + binary, "-test.v=test2json", *flags]
    proc = subprocess.run(cmd, timeout=180, env=env, capture_output=True, text=True)
    rows = [json.loads(line) for line in proc.stdout.splitlines()]
    passed = sorted(row["Test"] for row in rows if row["Action"] == "pass" and "Test" in row)
    if (proc.returncode or not rows or rows[-1]["Action"] != "pass" or not required.issubset(passed)
            or any(r["Action"] in ("skip", "fail") for r in rows)):
        raise RuntimeError("qualification failed: " + proc.stderr[-300:] + proc.stdout[-1400:])
    return passed


if __name__ == "__main__":
    print(json.dumps(dict(events=run("event.test", ["-test.timeout=2m", "-test.run", EVENTS], CASES,
                                     FUGUE_TEST_HAPROXY_BINARY=str(Path.cwd() / "haproxy")),
                          manager=run("manager.test", ["-test.timeout=45s"], {"TestStageQualifiedArchive"},
                                      FUGUE_TEST_HOST_PACKAGE=str(Path.cwd())),
                          hashes={f.name: hashlib.sha256(f.read_bytes()).hexdigest()
                                  for f in Path.cwd().iterdir() if f.is_file()})))
