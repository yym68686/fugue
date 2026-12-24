"""Deliver a previously qualified release to one unassigned host via its own updater."""
import base64
from datetime import datetime, timezone
import hashlib
import io
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
import zipfile
from urllib.request import urlopen

from deploy.native import publication as native
from deploy.native.attempt import ROOT, require_attempt

from scripts import edge_fleet_evidence as evidence
from scripts.publish_agent_edge_shadow import API as ArtifactAPI
from scripts.publish_node_resource_policy import API

CONFIG = Path("deploy/environments/production/edge-fleet/enrollment.json")
PAIRING = CONFIG.with_name("pairing.json")
HOSTS = CONFIG.with_name("hosts.json")
OPERATION = "operate-edge-host"
PAIR = "pair-edge-gateway"
TASK = "reconcile-edge-host"
PREPARE = "prepare-edge-host"
OUTCOME = {"inspect":"verified","enroll":"enrolled","check-role":"role-verified","prepare-role":"role-prepared"}
PREREQUISITE = {"enroll":"inspect", "prepare-role":"check-role"}


def capability(action):
    if action in ("inspect-inputs", "inspect-exit", "fence-cluster", "inspect-fence", "return-cluster", "observe", "maintain", "stage", "plan", "apply", "resolve"):
        return OPERATION
    if action in ("create-identity","bind-peer"):
        return PAIR
    return PREPARE if action in ("check-role","prepare-role") else TASK


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def digest(b):
    return hashlib.sha256(b).hexdigest()


def read(path):
    return json.loads(Path(path).read_bytes())


# These push-only enrollment declarations also need an inventory of the
# detached host. Never run them from the periodic reconciliation loop.
HOST_ADMIN = {"rebind-host", "exclude-dns", "restore-dns"}


def selected(paths):
    updates = [path for path in (CONFIG, PAIRING, HOSTS) if str(path) in paths]
    require(len(updates) <= 1, "only one host action per release")
    if updates == [HOSTS]:
        return HOSTS if read(HOSTS)["transition"] is not None else None
    if updates and read(updates[0])["action"] != "disabled":
        return updates[0]
    return None


def invoke(*args, data=None):
    return subprocess.run(args, input=data, check=True, stdout=subprocess.PIPE, timeout=180).stdout


def gh(path):
    # Public read-only compatibility for pre-native releases. Main itself
    # is always checked against the configured origin, without an API token.
    if path.endswith("/git/ref/heads/main"):
        branch = invoke("git", "ls-remote", "origin", "refs/heads/main").decode().split()
        require(len(branch) == 2 and branch[1] == "refs/heads/main", "different release branch")
        return {"object": {"sha": branch[0]}}
    require(re.fullmatch(r"repos/[\w.-]+/[\w.-]+/[\w./-]+", path), "unexpected metadata request")
    with urlopen("https://api.github.com/" + path, timeout=20) as response:
        return json.loads(response.read(2 << 20))


def proof_identity(d):
    if "publication" in d:
        require(re.fullmatch("sha256:[a-f0-9]{64}", d["publication"]) and not {"run", "attempt"} & d.keys(),
                "ambiguous native package identity")
        return {"publication": d["publication"]}
    require(all(type(d[k]) is int and 0 < d[k] < 2**53 for k in ("run", "attempt")), "invalid legacy run")
    return dict(run=d["run"], attempt=d["attempt"])


def native_archive(d, work):
    rev = d["revision"]
    require(re.fullmatch("[a-f0-9]{40}", rev), "expected package commit")
    record = ROOT / "records" / rev
    folder = record / "edge-host"
    declaration = (folder / "publication.json").read_bytes()
    require(native.digest(declaration) == d["publication"] and
            (folder / "verified").read_text().strip() == rev and
            (record / "state").read_text().strip() == "verified", "unfinished native publication")
    proof = native.verify(declaration, rev, native.PUBLIC)
    plan = read(record / "plan.json")
    require(proof["plan"] == plan["planDigest"] and proof["base"] == plan["baseSha"] and plan["headSha"] == rev
            and proof["generation"] == plan["hostPublication"]["generation"]
            and proof["qualification"] == native.digest((folder / "qualification.json").read_bytes())
            and proof["builder"] == (record / "job-id").read_text().strip()
            and proof["verifier"] == read(folder / "qualification-pod.json"), "native source evidence differs")
    arch = plan["hostPublication"]["arch"]
    require(arch in ("amd64", "arm64"), "unsupported Linux package")
    filename = "edge-host-linux-" + arch + ".tar.gz"
    for name in ("revision", "manifest.json", "verified-manifest.sha256", "package.sha256", filename):
        data = (folder / name).read_bytes()
        if name in ("manifest.json", filename):
            require(proof["assets"][name] == {"digest": native.digest(data), "size": len(data)},
                    "native release asset changed")
        with (work / name).open("xb") as out:
            out.write(data)


def target(d, snapshot, head):
    keys = set("schema generation action machine nodeUID bootHash revision manifest archive".split())
    keys.update(proof_identity(d))
    if capability(d["action"]) == PREPARE:
        keys.update(("role","budget","predecessor"))
        require(d["role"] in ("edge","dns") and type(d["budget"]) is int and 0 < d["budget"] < 2**63 and
                re.fullmatch("[0-9a-f]{64}", d["predecessor"]), "invalid role scope")
    elif "predecessor" in d:
        keys.add("predecessor")
        require(re.fullmatch("[0-9a-f]{64}",d["predecessor"]), "invalid manager predecessor")
    require(set(d) == keys and
            d["schema"] == "fugue.edge-host-enrollment/v1" and d["action"] in OUTCOME and
            type(d["generation"]) is int and d["generation"] > 0 and
            all(re.fullmatch("[0-9a-f]{64}", d[k]) for k in ("manifest", "archive", "bootHash")) and
            re.fullmatch("[0-9a-f]{40}", d["revision"]), "incomplete enrollment")
    return member(d, snapshot, head)


def member(d, snapshot, head):
    require(snapshot["revision"] == head and snapshot["schema"] == "fugue.edge-host-inventory/v1", "stale inventory")
    rows = [v for v in snapshot["nodes"] if v["machine"] == d["machine"]]
    require(len(rows) == 1, "ambiguous machine inventory")
    row = rows[0]
    require(row["nodeUID"] == d["nodeUID"] and row["bootID"] and digest(row["bootID"].encode()) == d["bootHash"]
            and row["state"] in ("candidate", "blocked") and not row["clusterRoles"] and
            set(row["dependencies"]) <= {"dns_handoff", "ssh_handoff"} and any(row["roles"].values()),
            "machine changed or carries other workloads")
    if "role" in d:
        require(row["roles"].get(d["role"]) is True,"role is not assigned to this node")
    return row


def registered_updater(api, row, action):
    items = api("GET", "/v1/node-updaters")["node_updaters"]
    matches = [v for v in items if v.get("status") == "active" and
               (v.get("machine_id") == row["machine"] or v.get("cluster_node_name") == row["node"])]
    require(len(matches) == 1, "expected one active updater")
    item = matches[0]
    require(item.get("machine_id") == row["machine"] and item.get("cluster_node_name") == row["node"] and
            item.get("id"), "updater registration changed")
    when = datetime.fromisoformat((item.get("last_heartbeat_at") or item["last_seen_at"]).replace("Z", "+00:00"))
    age = (datetime.now(timezone.utc)-when).total_seconds()
    permitted = capability(action) == OPERATION or "standalone-host" not in item["capabilities"]
    require(-5 <= age < 900 and capability(action) in item["capabilities"] and permitted,
            "host cannot accept a fresh enrollment")
    return item


def registration(api, row, action):
    return registered_updater(api, row, action)["id"]


def qualified(d, work, repo, history=None):
    invoke("git", "merge-base", "--is-ancestor", d["revision"], "HEAD")
    if "publication" in proof_identity(d):
        native_archive(d, work)
    else:
        source = gh(f"repos/{repo}/actions/runs/{d['run']}/attempts/{d['attempt']}")
        require(source["head_sha"] == d["revision"] and source["event"] == "push" and
                source["head_branch"] == "main" and source["path"] == ".github/workflows/ci.yml" and
                source["conclusion"] == "success" and source["head_repository"]["full_name"] == repo,
                "unqualified source run")
        retained = history is not None and history.restore_package(d, work)
        if not retained:
            legacy_assets(d, work, repo)
    m, archive, hashes = package(work, d["revision"])
    require(all(d[k] == value for k, value in hashes.items()), "package differs from declared digests")
    if history is not None:
        history.remember_package(d, work)
    return m, archive


def package(work, head):
    m = read(work/"manifest.json")
    signed = digest((work/"manifest.json").read_bytes())
    require(m["revision"] == head and m["schema"] == "fugue.edge-host-package/v1"
            and m["arch"] in ("amd64", "arm64") and (work/"revision").read_text().strip() == head
            and (work/"verified-manifest.sha256").read_text().strip() == signed, "manifest mismatch")
    archive = work/("edge-host-linux-" + m["arch"] + ".tar.gz")
    require(0 < archive.stat().st_size <= 256 << 20, "invalid package length")
    sha = digest(archive.read_bytes())
    require((work/"package.sha256").read_text().splitlines() ==
            [signed + "  manifest.json", sha + "  " + archive.name], "package checksum mismatch")
    return m, archive, dict(manifest=signed, archive=sha)


def legacy_download(repo, rev, name, expected):
    require(re.fullmatch(r"[\w.-]+/[\w.-]+", repo) and re.fullmatch("[0-9a-f]{40}", rev)
            and re.fullmatch(r"(edge-host-linux-(amd64|arm64)\.tar\.gz|manifest\.json)", name),
            "invalid legacy asset")
    with urlopen(f"https://github.com/{repo}/releases/download/edge-host-{rev}/{name}", timeout=90) as response:
        require(response.geturl().startswith("https://"), "insecure asset")
        data = response.read((256 << 20) + 1)
    require(0 < len(data) <= 256 << 20 and digest(data) == expected, "legacy digest mismatch")
    return data


def legacy_assets(d, work, repo):
    # Only an existing signed checkpoint or the original successful
    # qualification archive may supply the historical verification files.
    name = f"edge-event-qualification-{d['run']}-{d['attempt']}"
    listing = json.loads(evidence.get(repo, f"runs/{d['run']}/artifacts?name={name}"))
    artifact, = listing["artifacts"]
    data = evidence.archive(repo, artifact, run=d["run"], head=d["revision"], name=name)
    with zipfile.ZipFile(io.BytesIO(data)) as zip_file:
        for filename in ("revision", "manifest.json", "verified-manifest.sha256", "package.sha256"):
            require(zip_file.namelist().count(filename) == 1 and zip_file.getinfo(filename).file_size < 1 << 20,
                    "ambiguous qualification record")
            (work / filename).write_bytes(zip_file.read(filename))
    name = "edge-host-linux-" + read(work / "manifest.json")["arch"] + ".tar.gz"
    (work / name).write_bytes(legacy_download(repo, d["revision"], name, d["archive"]))


def distribute(d, archive, repo):
    if "publication" in d:
        origin = read(CONFIG.parent.parent / "node-resource-policy" / "targets.json")["origin"]
        for name, expected in ((archive.name, d["archive"]), ("manifest.json", d["manifest"])):
            native.public_asset(origin, d["revision"], name, "sha256:" + expected, (archive.parent / name).stat().st_size)
        return
    tag = "edge-host-" + d["revision"]
    release = gh(f"repos/{repo}/releases/tags/{tag}")
    ref = gh(f"repos/{repo}/git/ref/tags/{tag}")
    require(ref["object"]["type"] == "commit" and ref["object"]["sha"] == d["revision"] and
            not release["draft"] and release["prerelease"], "wrong release tag")
    for name, sha in ((archive.name, d["archive"]), ("manifest.json", d["manifest"])):
        assets = [a for a in release["assets"] if a["name"] == name]
        require(len(assets) == 1 and assets[0]["digest"] == "sha256:"+sha and
                assets[0]["size"] == (archive.parent/name).stat().st_size, "unexpected published package")


def command(d, row, m, updater, head, repo):
    now = int(time.time())
    fields = dict(schema="fugue.edge-host-command/v1", action=d["action"], machine=row["machine"],
                  node=row["node"], boot=row["bootID"], updater=updater, issued=now, expires=now+900,
                  head=head, repository=repo, revision=d["revision"], archive=d["archive"], manifest=d["manifest"],
                  arch=m["arch"], manager=m["files"]["bin/fugue-edge-host"], predecessor=d.get("predecessor","absent"))
    if capability(d["action"]) == PREPARE:
        fields.update(role=d["role"], budget=d["budget"])
    else:
        require(fields["predecessor"] != fields["manager"], "unchanged manager")
    return fields


def issue(d, row, m, updater, head, repo, private):
    fields = command(d, row, m, updater, head, repo)
    return sign(fields, private), fields


def sign(fields, private):
    data = json.dumps(fields, sort_keys=True, separators=(",", ":")).encode()
    return {"statement": base64.b64encode(data).decode(), "signature": sign_bytes(data, private)}


def sign_bytes(data, private):
    with tempfile.TemporaryDirectory() as name:
        path = Path(name)/"statement"
        path.write_bytes(data)
        sig = invoke("openssl", "pkeyutl", "-sign", "-rawin", "-in", str(path), "-inkey", "/dev/stdin", data=private)
    return sig.hex()


def receipt(payload, fields):
    expected = {k: fields[k] for k in ("machine", "boot", "head", "manager", "manifest")}
    expected["statement"] = digest(base64.b64decode(payload["statement"]))
    expected["state"] = OUTCOME[fields["action"]]
    return expected


def observed_task(api, task_id):
    require(re.fullmatch(r"[A-Za-z0-9_-]{1,160}", task_id), "invalid inspection reference")
    items = api("GET", "/v1/node-update-tasks?task_id="+task_id+"&limit=1")["tasks"]
    require(len(items) == 1 and items[0]["id"] == task_id, "missing updater readback")
    return items[0]


def verify_inspection(api, prior, expected):
    task = observed_task(api, prior["task"])
    require(task["status"] == "completed", "previous inspection did not finish")
    payload = task["payload"]
    observed = json.loads(base64.b64decode(payload["statement"], validate=True))
    # The API verified the signature at creation and claim. Compare the full
    # command except the per-issuance validity interval and the changed action.
    inspected = {**expected, "issued":observed["issued"], "expires":observed["expires"]}
    require(observed == inspected and readback(task, inspected) == receipt(payload, inspected) and
            prior == {**receipt(payload, inspected), "task":task["id"]}, "previous inspection differs")


def last_edit(base, path):
    return invoke("git", "log", "--first-parent", "-1", "--format=%H", base, "--", str(path)).decode().strip()


def published_receipt(repo, base, path, history=None):
    """A main push may contain more commits after the declaration edit.

    Walk forward within this exact revision of the file. Only commits with
    no push at all can be skipped. A failed or ambiguous run is a barrier.
    """
    edit = last_edit(base, path)
    require(re.fullmatch("[a-f0-9]{40}", edit), "missing declaration history")
    candidates = [edit]
    if edit != base:
        commits = invoke("git", "rev-list", "--first-parent", "--reverse", edit+".."+base).decode()
        candidates.extend(commits.splitlines())
    # Bound remote requests even for a long-lived unchanged declaration.
    for commit in candidates[:12]:
        run = publication(repo, commit)
        if run is not None:
            return commit, history.receipt(commit, run) if history else download_receipt(repo, commit, run)
    raise ValueError("missing main push for declaration")


def publication(repo, head):
    require(re.fullmatch("[0-9a-f]{40}", head), "unexpected release commit")
    record = ROOT / "records" / head
    if (record / "fleet").is_dir():
        folder = record / "fleet"
        proof = read(folder / "result.json")
        attempt = read(folder / "attempt.json")
        require((record / "state").read_text().strip() == "verified"
                and (folder / "verified").read_text().strip() == head
                and proof["commit"] == attempt["revision"] == head and proof["event"] == "push"
                and proof["invocation"] == "native-" + attempt["invocation"]
                and proof["declaration"]["action"] == "host", "unverified host transition")
        return proof["invocation"]
    runs = json.loads(evidence.get(repo, f"workflows/ci.yml/runs?head_sha={head}&branch=main&event=push"))
    if runs["total_count"] == 0 and not runs["workflow_runs"]:
        return None
    require(runs["total_count"] == len(runs["workflow_runs"]) == 1, "ambiguous declaration push")
    run = runs["workflow_runs"][0]
    require(run["head_sha"] == head and run["head_branch"] == "main" and run["event"] == "push" and
            run["status"] == "completed" and run["conclusion"] == "success" and run["run_attempt"] == 1 and
            run["head_repository"]["full_name"] == repo and run["path"] == ".github/workflows/ci.yml",
            "declaration push did not finish successfully on the first attempt")
    return str(run["id"])


def previous_receipt(repo, head, history=None):
    run = publication(repo, head)
    require(run is not None, "missing successful inspection push")
    return history.receipt(head, run) if history else download_receipt(repo, head, run)


def download_receipt(repo, head, run):
    if str(run).startswith("native-"):
        require(publication(repo, head) == run, "native Fleet attempt differs")
        folder = ROOT / "records" / head / "fleet"
        data = (folder / "registration.json").read_bytes()
        require(read(folder / "result.json")["registration"] == native.digest(data), "host receipt changed")
        return json.loads(data)
    name = f"edge-host-enrollment-{run}-1"
    listing = json.loads(evidence.get(repo, f"runs/{run}/artifacts?name={name}"))
    require(listing["total_count"] == len(listing["artifacts"]) == 1, "missing or ambiguous enrollment")
    raw = evidence.archive(repo, listing["artifacts"][0], run=run, head=head, name=name)
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        require(archive.namelist() == ["registration.json"] and
                archive.getinfo("registration.json").file_size <= 1 << 20, "unexpected enrollment archive")
        # Both single-host and paired receipts are bound by the workflow
        # archive. Each operation checks its own signed fields and task IDs.
        return json.loads(archive.read("registration.json"))


def submit(api, payload, fields):
    return api("POST", "/v1/node-update-tasks", {"node_updater_id": fields["updater"],
               "type": capability(fields["action"]), "payload": payload})["task"]


def completed(api, tasks):
    for delay in (10, 20, 35, 60, 90, 120, 150, 180, 180, 90):
        pending = [key for key, t in tasks.items() if t["status"] != "completed"]
        if not pending:
            return
        require(all(tasks[key]["status"] in ("pending","running") for key in pending), "host declined operation")
        time.sleep(delay)
        for key in pending:
            tasks[key] = observed_task(api, tasks[key]["id"])
    require(all(t["status"] == "completed" for t in tasks.values()), "inspect task status before any new enrollment")


def deliver(api, payload, fields):
    tasks = {"enrollment": submit(api, payload, fields)}
    completed(api, tasks)
    task = tasks["enrollment"]
    expected = receipt(payload, fields)
    require(readback(task,fields) == expected, "host receipt mismatch")
    return {**expected,"task":task["id"]}


def readback(task, fields):
    require(task["type"] == capability(fields["action"]) and task["node_updater_id"] == fields["updater"] and
            task["machine_id"] == fields["machine"] and task["cluster_node_name"] == fields["node"],
            "receipt targets another machine")
    return json.loads(task["result_message"])


def credential(name):
    path = ROOT / "keys" / name
    require(path.is_file() and not path.is_symlink() and path.stat().st_uid == os.getuid() and
            not path.stat().st_mode & 0o077, "missing or unsafe native host credential")
    return path.read_bytes()


def main():
    require_attempt(push=True)
    private = credential("host.pem")
    token = credential("host-api").decode().strip()
    repo, head, base = (os.environ[k] for k in ("FUGUE_FLEET_REPOSITORY","FUGUE_FLEET_COMMIT","FLEET_BASE_SHA"))
    require(os.environ["FUGUE_FLEET_EVENT"] == "push" and os.environ["FUGUE_FLEET_REF"] == "refs/heads/main" and
            os.environ["FUGUE_FLEET_ATTEMPT"] == "1" and re.fullmatch("[0-9a-f]{40}",base), "requires a fresh main push")
    require(invoke("git","rev-parse","HEAD").decode().strip()==head, "unexpected checkout")
    path = selected(invoke("git","diff","--no-renames","--name-only",base+"..."+head,"--",str(CONFIG.parent)).decode().splitlines())
    require(path is not None,"missing host action")
    d = read(path)
    prev = json.loads(invoke("git","show",base+":"+str(path)))
    require(d["generation"] == prev["generation"]+1, "expected exactly one enrollment change")
    if path != HOSTS and d["action"] in PREREQUISITE:
        require(prev["action"] == PREREQUISITE[d["action"]] and {**prev,"action":d["action"],"generation":d["generation"]} == d,
                "inspection did not target this host release")
    snapshot = read(sys.argv[1])
    cfg = read(CONFIG.parent.parent/"node-resource-policy"/"targets.json")
    api = API(cfg["origin"], token)
    spki = invoke("openssl", "pkey", "-pubout", "-outform", "DER", data=private)
    installer = api("GET", "/install/node-updater.sh")
    require(len(spki) == 44 and ('ISSUER = "' + base64.b64encode(spki).decode()+'"') in installer,
            "API issuer differs from production signer")
    if path == CONFIG and d["action"] in HOST_ADMIN:
        from scripts.edge_host_admin import operate
        host_api = ArtifactAPI(api.origin, token, response_limit=64 << 20, timeout=120)
        result = operate(host_api, d, snapshot, repo, head, private, spki, installer)
        Path(sys.argv[2]).write_text(json.dumps(result, sort_keys=True)+"\n")
        return
    if path == HOSTS:
        from scripts.edge_fleet_host import STANDALONE, TRAFFIC, transition
        from scripts.edge_host_checkpoint import History, issuer
        intent = transition(d)
        history = None
        if intent["action"] in STANDALONE | {"detach"}:
            require(spki == issuer(), "declared host issuer differs from production")
            history = History(repo, intent["machine"], intent.get("detachment", head),
                              snapshot.get("checkpoint"), spki)
        if intent["action"] in STANDALONE:
            from scripts.edge_host_standalone import operate
        elif intent["action"] in TRAFFIC:
            from scripts.edge_host_handoff import handoff as operate
        else:
            from scripts.edge_host_operations import operate
        # The installer is plaintext. Versioned host calls need a bounded
        # JSON reader that preserves HTTP status for DNS publication changes.
        host_api = ArtifactAPI(api.origin, token, response_limit=64 << 20)
        args = (host_api, d, prev, snapshot, repo, base, head, private)
        result = operate(*args, history=history) if history else operate(*args)
        out = Path(sys.argv[2])
        out.write_text(json.dumps(result, sort_keys=True)+"\n")
        if history:
            envelope = history.seal(result, head, os.environ["FUGUE_FLEET_RUN"], private)
            out.with_name("checkpoint.json").write_text(json.dumps(envelope, sort_keys=True)+"\n")
        return
    if path == PAIRING:
        from scripts.edge_gateway_pair import pair_hosts
        result = pair_hosts(api, d, prev, snapshot, repo, base, head, private)
        Path(sys.argv[2]).write_text(json.dumps(result,sort_keys=True)+"\n")
        return
    row = target(d,snapshot,head)
    with tempfile.TemporaryDirectory() as tmp:
        m,archive=qualified(d,Path(tmp),repo)
        updater=registration(api,row,d["action"])
        require(gh(f"repos/{repo}/git/ref/heads/main")["object"]["sha"] == head, "superseded enrollment")
        if d["action"] in PREREQUISITE:
            inspected_head, prior = published_receipt(repo, base, CONFIG)
            verify_inspection(api, prior,
                              command(prev, row, m, updater, inspected_head, repo))
        distribute(d,archive,repo)
        require(gh(f"repos/{repo}/git/ref/heads/main")["object"]["sha"] == head, "superseded before signature")
        payload, fields = issue(d,row,m,updater,head,repo,private)
        result = deliver(api,payload,fields)
        Path(sys.argv[2]).write_text(json.dumps(result,sort_keys=True)+"\n")
        print("Observed",result["state"],"for",row["node"],"manifest",result["manifest"])


if __name__ == "__main__":
    main()
