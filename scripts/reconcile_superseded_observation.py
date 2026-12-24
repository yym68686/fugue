"""Settle an expired, superseded verify-host after withdrawal.

An operator runs the reviewed successor's copy under the existing poll lock.
This command has no task writer or signing key. It cannot attest a withdrawal,
skip any other release, resume an activation or replace the installed manager.
"""
import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import time

from deploy.native import fleet, manager
from scripts import edge_host_checkpoint as cp, edge_host_enrollment as e, edge_host_traffic as traffic
from scripts.edge_fleet_host import transition
from scripts.edge_gateway_pair import canonical
from scripts.edge_host_handoff import independent_boot
from scripts.edge_host_operations import confirm, fields

require = e.require
ROOT = manager.ROOT
TERMINAL = "superseded observation"


def unchanged_verification(previous, interrupted, replacement):
    prior = transition(previous)
    intent = transition(interrupted)
    require(prior and prior["action"] == "withdraw-host" and
            interrupted["generation"] == previous["generation"] + 1 and
            intent == dict(prior, action="verify-host") and
            replacement == dict(interrupted, generation=interrupted["generation"] + 1),
            "only an identical reissued withdrawal observation can supersede this attempt")
    transition(replacement)
    return intent


def expired_observation(history, task, expected, prior, now):
    require(len(history) == 2 and history[0]["id"] == task["id"] and
            history[1]["id"] == prior["receipts"][-1]["task"] and
            all(item["status"] == "completed" for item in history), "unsettled or intervening host tasks")
    receipt = confirm(task, expected)
    result = receipt["result"]
    require(expected["action"] == "maintain" and set(result) == {"observed", "until"} and result["observed"] == prior["selected"] and
            type(result["until"]) is int and 0 < result["until"] < now, "different listener or unexpired maintenance")
    return receipt


def verify_attempt(work, head, base):
    lane = work / "fleet"
    attempt = e.read(lane / "attempt.json")
    require(attempt == dict(revision=head, base=base, event="push", invocation=attempt["invocation"]) and
            re.fullmatch("[a-f0-9]{32}", attempt["invocation"]), "unexpected native attempt")
    require(work.resolve() == work and not any(p.is_symlink() for p in work.rglob("*")) and
            (work / "state").read_text().strip() in ("executing fleet", TERMINAL) and
            {p.name for p in lane.iterdir()} == {"attempt.json", "parent", "parent-plan.sha256", "parent-plan.tar",
                                               "plan.log", "enroll.log", "summary.md"}, "operation already has an outcome")
    parent = lane / "parent"
    fleet.verify_seal(parent)
    observation = e.read(parent / "observations.json")
    require({p.name for p in parent.iterdir()} == {"host-inventory.json", "observations.json"} and
            observation["commit"] == head and not observation["attempts"], "not an observation-only Fleet plan")
    return attempt


def check_live(repo, head, base, intent):
    namespace = e.read(cp.POLICY)["namespace"]
    envelope = cp.retained(namespace, intent, repo)
    record = cp.verify(envelope, repo, intent["machine"], cp.issuer())
    last = record["receipts"][base]
    require(record["head"] == base and last["run"] == e.publication(repo, base) and
            last["receipt"] == e.download_receipt(repo, base, last["run"]), "different signed withdrawal predecessor")
    prior = last["receipt"]
    require(prior["head"] == base and prior["machine"] == intent["machine"] and prior["receipts"] and
            prior["receipts"][-1]["action"] == "maintain", "unexpected prior task")
    live = prior["selected"]["live"]
    require(prior["action"] == "withdraw-host" and prior["fence"] == intent["fence"] and
            not prior["discovery"]["stopped"]["announcement"] and live["current"]["manifest"] == intent["manifest"],
            "withdrawal not witnessed")
    anchor = record["receipts"][intent["detachment"]]["receipt"]
    pair = e.read(e.PAIRING)["pair"]
    row = dict(node=pair["sender"], group=pair["group"], machine=intent["machine"], bootID=anchor["boot"])
    origin = e.read(e.CONFIG.parent.parent / "node-resource-policy/targets.json")["origin"]
    api = e.ArtifactAPI(origin, e.credential("host-api").decode().strip())
    updater = anchor["updater"]
    history = api("GET", f"/v1/node-update-tasks?node_updater_id={updater}&limit=2&details=false")["tasks"]
    require(len(history) == 2, "missing handoff history")
    task = e.observed_task(api, history[0]["id"])
    expected = fields(dict(intent, action="maintain"), dict(row, bootID=live["boot"]), updater, head)
    receipt = expired_observation(history, task, expected, prior, int(time.time()))
    current = independent_boot(api, row, updater, intent["fence"], since=receipt["result"]["until"], max_age=900)
    admission = traffic.maintenance_status(api, row, intent["listen"])
    require(current["bootID"] == live["boot"] and admission["invocation"] == live["invocation"] and
            admission["hold"] == "maintenance", "withdrawn listener changed")
    traffic.endpoint(api, row, intent["listen"], drained=True)
    return dict(task=receipt["task"], statement=receipt["statement"], observation=prior["selected"]["digest"],
                checkpoint=e.digest(canonical(envelope)), expired=receipt["result"]["until"])


def settle(head, replacement, apply):
    git = manager.run
    base = manager.revision(git("git", "rev-parse", head + "^"))
    require(Path.cwd() == ROOT / "repo" and os.getuid() == 0 and ROOT.resolve() == ROOT and
            git("git", "rev-parse", "HEAD") == head and
            (ROOT / "cursor").read_text().strip() == base, "not the blocked native checkout")
    git("git", "diff", "--quiet", "HEAD", "--")
    chain = git("git", "rev-list", "--first-parent", "--reverse", base + ".." + replacement).splitlines()
    require(len(chain) >= 2 and chain[0] == head and chain[-1] == replacement, "different release lineage")
    require(git("git", "rev-list", "--first-parent", head + ".." + replacement, "--", str(e.HOSTS)).splitlines()
            == [replacement] and git("git", "diff", "--name-only", base, head) == str(e.HOSTS),
            "intervening host declaration")
    require(not git("git", "rev-list", "--first-parent", head + ".." + replacement + "^", "--",
                    "deploy/environments/production/edge-fleet", "deploy/environments/production/node-worker-handoff"),
            "other intervening Fleet declaration")
    require(git("git", "diff", "--name-only", replacement + "^", replacement, "--",
                "deploy/environments/production") == str(e.HOSTS), "multiple successor actions")
    git("git", "diff", "--quiet", head, replacement, "--", "deploy/native", "scripts/edge_host_*.py",
        "scripts/edge_fleet*.py", "deploy/releases/api/deployment.json")
    declarations = [json.loads(git("git", "show", commit + ":" + str(e.HOSTS)))
                    for commit in (base, head, replacement)]
    intent = unchanged_verification(*declarations)
    work = ROOT / "records" / head
    scope = manager.plan_scope(e.read(work / "plan.json"), head, base)
    require(scope == dict(native=[], external=[], splitRequired=False, hostPublication=False,
                          fleet=dict(action="host", path=str(e.HOSTS))), "mixed native attempt")
    attempt = verify_attempt(work, head, base)
    repo = git("git", "remote", "get-url", "origin").removeprefix("https://github.com/").removesuffix(".git")
    observed = check_live(repo, head, base, intent)
    require(git("git", "ls-remote", "origin", "refs/heads/main").split() == [replacement, "refs/heads/main"] and
            (ROOT / "cursor").read_text().strip() == base, "successor or predecessor changed")
    outcome = dict(attempt=attempt, replacement=replacement, outcome=TERMINAL, evidence=observed)
    print(json.dumps(outcome, sort_keys=True), flush=True)
    if apply:
        target = work / "superseded.json"
        if target.exists():
            require(e.read(target) == outcome, "another supersession")
        else:
            manager.atomic(target, json.dumps(outcome, sort_keys=True))
        require(e.read(target) == outcome and (ROOT / "cursor").read_text().strip() == base,
                "supersession readback differs")
        manager.atomic(work / "state", TERMINAL)
        manager.commit_cursor(ROOT / "cursor", head, scope)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("head", type=manager.revision)
    parser.add_argument("replacement", type=manager.revision)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    os.umask(0o077)
    os.environ["KUBECONFIG"] = "/etc/rancher/k3s/k3s.yaml"
    with (ROOT / "poll.lock").open("r") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        settle(args.head, args.replacement, args.apply)


if __name__ == "__main__":
    main()
