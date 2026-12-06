"""Select exact ACME-capable DNS readers during an observed business DNS outage."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
import argparse
import base64
import fcntl
import hashlib
import json
import os
import re
import secrets
import subprocess
import time

from scripts import platform_acme_dns_wire as wire
from scripts import publish_platform_acme_lease as publisher
from scripts import reconcile_dns_transport as transport

REVISION = publisher.REVISION


def validate(config, readers, policy):
    handoff = config["acme_handoff"]
    if (not isinstance(handoff, dict) or set(handoff) != {"failed_query", "predecessors"} or
            type(handoff["predecessors"]) is not list or not 1 <= len(handoff["predecessors"]) <= 8 or
            config["namespace"] != readers["namespace"] or config["handoffs"] or
            config["rollback_generation"] != config["generation"] + 1):
        raise ValueError("ACME DNS handoff must be isolated from ordinary listener changes")
    failed = handoff["failed_query"]
    if not isinstance(failed, dict) or set(failed) != {"hostname", "type"} or failed["type"] not in ("A", "AAAA"):
        raise ValueError("invalid ACME DNS handoff failure query")
    protected = tuple((row["hostname"], row["type"]) for row in policy["queries"])
    failure_query = (failed["hostname"], failed["type"])
    if (len(set(protected)) != len(protected) or not 3 <= len(protected) <= 16 or
            failure_query not in protected or set(policy["servers"]) != {row["address"] for row in readers["readers"]} or
            not {(readers["zone"], "NS"), (readers["zone"], "SOA")}.issubset(protected) or
            any(kind not in wire.TYPES or not all(re.fullmatch(publisher.NAME, part) for part in name.split("."))
                for name, kind in protected)):
        raise ValueError("invalid ACME DNS handoff observation policy")
    sources = {}
    for row in handoff["predecessors"]:
        if (set(row) != {"listener", "selector", "service_uid", "pod_uid", "revision", "image", "generation"} or
                row["listener"] in sources or not transport.valid_listener_selector(row["selector"]) or
                not all(re.fullmatch(pattern, row[k]) for k, pattern in (("service_uid", publisher.UID),
                        ("pod_uid", publisher.UID), ("revision", r"[a-f0-9]{40}"), ("image", publisher.IMAGE))) or
                type(row["generation"]) is not int or not 1 <= row["generation"] < config["generation"]):
            raise ValueError("ACME DNS handoff requires exact predecessor identity")
        sources[row["listener"]] = row
    if set(sources) != {row["name"] for row in config["listeners"] if row["port"] == 53}:
        raise ValueError("ACME DNS handoff must declare every public predecessor")
    return sources, protected, failure_query


def get_service(config, listener):
    return transport.read_json("get", "service", listener["name"], "-n", config["namespace"], "-o", "json")


def selection(config, listener, service, source, reader):
    meta = service["metadata"]
    case = ("old" if (service["spec"].get("selector") == source["selector"] and
                      meta["annotations"][transport.GENERATION] == str(source["generation"])) else
            "new" if (service["spec"].get("selector") == listener["selector"] and
                      meta["annotations"][transport.GENERATION] == str(config["generation"])) else "")
    declared = dict(listener, selector=source["selector"]) if case == "old" else listener
    expected = transport.service(config, declared)
    transport.validate_existing(service, expected)
    if (not case or meta["uid"] != source["service_uid"] or
            meta["uid"] != reader["public_service_uid"] or reader["public_service"] != listener["name"] or
            reader["port"] != listener["targetPort"] or source["selector"] == listener["selector"] or
            meta["annotations"][transport.DIGEST] != expected["metadata"]["annotations"][transport.DIGEST]):
        raise ValueError("live public DNS socket differs from the declared handoff")
    return case


def verify_old(config, listener, current, source, item, verifier, *, endpoints=True):
    ns = config["namespace"]
    node = transport.listener_node(listener)["metadata"]
    if node["uid"] != item["node_uid"]:
        raise ValueError("ACME DNS predecessor node identity changed")
    backend = transport.handoff_backend(ns, source["selector"], node["name"], listener["targetPort"], read_runtime=False)
    pod = backend["pod"]
    if (pod["metadata"]["uid"] != source["pod_uid"] or pod["metadata"]["annotations"].get(REVISION) != source["revision"] or
            transport.staged_backend_binding(backend, ns, listener["targetPort"])["recovery"]["candidate_image"] != source["image"]):
        raise ValueError("ACME DNS predecessor Pod or immutable image changed")
    if not any(s.get("ready") is True and s.get("imageID", "").removeprefix("docker-pullable://") == source["image"]
               for s in pod["status"]["containerStatuses"]):
        raise ValueError("ACME DNS predecessor running image changed")
    if endpoints:
        slices = transport.read_json("get", "endpointslices", "-n", ns, "-l",
                                     "kubernetes.io/service-name=" + listener["name"], "-o", "json")["items"]
        transport.validate_handoff_endpoints(current, pod, slices, listener["targetPort"])
    return publisher.authenticated_checkpoint(backend, ns, source["image"], verifier, config["zone"], node["name"])


def equivalent(left, right):
    keys = ("release_id", "parent_hash", "fence", "assignment", "plan_digest")
    if any(left[k] != right[k] for k in keys):
        raise ValueError("ACME DNS backends have different authenticated serving assignments")


def equivalent_content(left, right):
    # Both assignments are authenticated independently. Gray and full can
    # have different releases/fences for the exact same signed artifact;
    # each reader still uses its own fence for its TXT lease.
    fields = ("artifact_kind", "scope_key", "artifact_id", "content_hash",
              "expected_generation", "generation_sequence", "release_set_id")
    if (any(left[k] != right[k] for k in ("plan_digest", "parent_hash")) or
            any(not left["assignment"].get(k) or left["assignment"][k] != right["assignment"].get(k) for k in fields)):
        raise ValueError("ACME DNS backends have different signed serving content")


def measurements(address, port, queries):
    pairs = [(tcp, name, kind) for tcp in (False, True) for name, kind in queries]
    with ThreadPoolExecutor(max_workers=16) as pool:
        return dict(zip(pairs, pool.map(lambda p: wire.query(address, port, *p), pairs), strict=True))


def baseline(samples, failed, *, zone):
    for (tcp, name, kind), answer in samples.items():
        if (name, kind) == failed:
            if answer != (2, (), ()):
                raise ValueError("ACME DNS handoff requires observed authoritative SERVFAIL on both transports")
        elif (answer[0] not in (0, 3) or
              (name == zone and kind in ("NS", "SOA") and (answer[0] != 0 or not answer[1]))):
            raise ValueError("ACME DNS handoff cannot establish a protected wire baseline")
        if samples[(not tcp, name, kind)] != answer:
            raise ValueError("ACME DNS baseline differs across UDP and TCP")


def compare(expected, actual):
    if expected != actual:
        changed = next(key for key in expected.keys() | actual.keys() if expected.get(key) != actual.get(key))
        raise ValueError(f"DNS wire answer changed on {'TCP' if changed[0] else 'UDP'} {changed[1]} {changed[2]}")


def signed_txt(address, port, challenge, prior, token):
    actual = measurements(address, port, ((challenge, "TXT"),))
    record = (challenge, wire.TYPES["TXT"], (token.encode("ascii").hex(),))
    for key, answer in actual.items():
        old = prior[key]
        if (old[0] not in (0, 3) or answer[0] != 0 or answer[2] or record in old[1] or
                set(answer[1]) != set(old[1]) | {record}):
            raise ValueError("exact signed ACME TXT not observed alongside the predecessor TXT set")


def wait_for(check, seconds):
    deadline = time.monotonic() + seconds
    while True:
        try:
            return check()
        except (ValueError, OSError, transport.ObservationUnavailable):
            if time.monotonic() >= deadline:
                raise
            time.sleep(1)


def switch(config, reader_config, policy, signer_home, verifier, fence, save, *, apply):
    sources, protected, failed = validate(config, reader_config, policy)
    config = {**config, "zone": reader_config["zone"]}
    active = {row["address"]: row for row in reader_config["readers"]}
    receipts, planned = [], []
    state = {"schema": "fugue.platform-acme-dns-handoff/v1", "generation": config["generation"],
             "dry_run": not apply, "listeners": receipts}
    save(state)
    fence()
    for listener in config["listeners"]:
        live = get_service(config, listener)
        expected = transport.service(config, listener)
        if listener["port"] != 53:
            transport.validate_existing(live, expected)
            if live["metadata"]["annotations"][transport.DIGEST] != expected["metadata"]["annotations"][transport.DIGEST]:
                raise ValueError("ACME DNS handoff cannot change a diagnostic listener")
            continue
        source, item = sources[listener["name"]], active[listener["address"]]
        if selection(config, listener, live, source, item) != "old":
            raise ValueError("ACME DNS handoff already selected; use the verified active renewal lane")
        operation = patch_operation(config, listener, live)
        transport.kubectl(*operation[0], "--dry-run=server", body=operation[1])
        planned.append((listener, source, item))
        receipts.append({"listener": listener["name"], "service_uid": source["service_uid"], "phase": "preflight"})
        save(state)
    if not apply:
        return
    # Gather the old wire baseline for each authority before projecting the temporary lease.
    challenge = "_acme-challenge." + reader_config["zone"]
    originals = {}
    for listener, source, item in planned:
        previous = measurements(listener["address"], 53, protected)
        baseline(previous, failed, zone=reader_config["zone"])
        originals[listener["name"]] = (previous, measurements(listener["address"], 53, ((challenge, "TXT"),)))
        live = publisher.config_map(reader_config, item, publisher.ownership(reader_config, item))
        if live and live.get("data"):
            raise ValueError("ACME DNS handoff refuses to replace an existing challenge projection")
    token = secrets.token_urlsafe(32)
    try:
        preview = publisher.project_all(reader_config, signer_home, [token], verifier,
                                        fence_release=fence, require_unselected=True)
        candidates = dict(zip((row["address"] for row in reader_config["readers"]), preview, strict=True))
        for (listener, source, item), report in zip(planned, receipts, strict=True):
            candidate = candidates[item["address"]]
            if candidate["selector"] != listener["selector"]:
                raise ValueError("ACME candidate selector differs from Git listener declaration")
            previous, prior_txt = originals[listener["name"]]
            compare(previous, measurements(candidate["pod_ip"], item["port"], protected))
            wait_for(lambda: signed_txt(candidate["pod_ip"], item["port"], challenge, prior_txt, token), 100)
            report.update(phase="private_txt_verified", candidate_pod_uid=candidate["pod_uid"],
                          predecessor_pod_uid=source["pod_uid"], release=candidate["release_id"],
                          parent_hash=candidate["parent_hash"], fence=candidate["fence"])
            save(state)
        # Change and verify one independently compensable socket at a time.
        for (listener, source, item), report in zip(planned, receipts, strict=True):
            candidate = candidates[item["address"]]
            previous, prior_txt = originals[listener["name"]]
            switch_one(config, reader_config, listener, source, item, candidate, verifier, fence, protected,
                       previous, prior_txt, challenge, token, report, lambda: save(state))
    finally:
        fence()
        for _, _, item in planned:
            owner = publisher.ownership(reader_config, item)
            existing = publisher.config_map(reader_config, item, owner)
            if existing and existing.get("data"):
                clear_preview(reader_config, item, owner, existing, token)
    state["all_public_sockets_verified"] = True
    save(state)


def clear_preview(config, item, owner, existing, token):
    envelope = existing["data"][publisher.KEY]
    publisher.platform_acme_signer.check_signature(config["public_key"], envelope)
    lease = json.loads(base64.b64decode(json.loads(envelope)["payload"], validate=True))
    if lease["values"] != [token]:
        raise ValueError("ACME projection changed; refusing to clear a different challenge")
    publisher.project(config, item, owner, None, expected=existing)


def patch_operation(config, listener, live):
    command = ("patch", "service", listener["name"], "-n", config["namespace"], "--type=json",
               "--field-manager=" + transport.MANAGER, "--patch-file=/dev/stdin")
    return command, json.dumps(transport.update_patch(live, transport.service(config, listener))), listener, live, None


def switch_one(config, readers, listener, source, item, candidate, verifier, fence, protected, previous,
               prior_txt, challenge, token, report, save):
    address = listener["address"]
    fence()
    live = get_service(config, listener)
    if selection(config, listener, live, source, item) != "old":
        raise ValueError("ACME DNS predecessor changed before apply")
    with ThreadPoolExecutor(max_workers=2) as pool:
        old_check = pool.submit(verify_old, config, listener, live, source, item, verifier)
        candidate_check = pool.submit(publisher.reader, readers, item, verifier, require_unselected=True)
        old, begin = old_check.result(), candidate_check.result()
    equivalent_content(old, begin)
    equivalent(candidate, begin)
    if candidate["pod_uid"] != begin["pod_uid"]:
        raise ValueError("ACME DNS candidate Pod changed after direct wire verification")
    compare(previous, measurements(address, 53, protected))
    signed_txt(begin["pod_ip"], item["port"], challenge, prior_txt, token)
    operation = patch_operation(config, listener, live)
    acknowledged = False
    attempted = False
    witness = {"node_uid": item["node_uid"], "old_uid": source["pod_uid"], "previous_revision": source["revision"]}
    control = config["zone"], "SOA"
    try:
        with closing(wire.open_socket(address, 53, True)) as stream:
            established = wire.exchange(stream, True, *control)
            if established != previous[(True, *control)]:
                raise ValueError("existing DNS TCP flow does not match the baseline")
            attempted = True
            transport.kubectl(*operation[0], body=operation[1])
            acknowledged = True
            def verify_public():
                try:
                    current_tcp = wire.exchange(stream, True, *control)
                except OSError as error:
                    raise RuntimeError("existing DNS TCP flow closed at cutover") from error
                if current_tcp != established:
                    raise RuntimeError("existing DNS TCP flow changed at cutover")
                signed_txt(address, 53, challenge, prior_txt, token)
                compare(previous, measurements(address, 53, protected))
            wait_for(verify_public, 20)
        fresh = get_service(config, listener)
        if selection(config, listener, fresh, source, item) != "new":
            raise ValueError("public DNS Service does not match the applied handoff")
        end = publisher.reader(readers, item, verifier, require_selected=True)
        equivalent(begin, end)
        if end["pod_uid"] != begin["pod_uid"]:
            raise ValueError("public DNS candidate Pod changed at cutover")
        report.update(phase="public_txt_verified", transports=["udp", "tcp"], existing_tcp_preserved=True,
                      protected_queries=len(protected), predecessor_release=old["release_id"], predecessor_fence=old["fence"],
                      challenge_digest="sha256:" + hashlib.sha256(token.encode()).hexdigest())
        save()
    except (ValueError, OSError, RuntimeError, subprocess.SubprocessError, KeyboardInterrupt):
        if attempted:
            report["phase"] = "compensation_started"
            save()
            def before_restore(backend, node_name):
                proof = publisher.authenticated_checkpoint(backend, config["namespace"], source["image"],
                                                           verifier, config["zone"], node_name)
                equivalent(proof, old)
            transport.restore_staged_listener(config, operation, witness, acknowledged, verify_predecessor=before_restore)
            wait_for(lambda: compare(previous, measurements(address, 53, protected)), 20)
            report["phase"] = "compensated_and_wire_verified"
            save()
        raise


def main():
    from scripts import renew_platform_wildcard as renewal

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("declaration", type=Path)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--home", type=Path, required=True)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--verifier", required=True)
    args = parser.parse_args()
    renewal_path = Path("deploy/environments/production/platform-wildcard/renewal.json").resolve()
    policy_path = Path("deploy/environments/production/dns-observation/public.json")
    preview = renewal_path.with_name("readers-preview.json")
    try:
        if args.home.is_symlink() or args.home.stat().st_uid != os.getuid() or args.home.stat().st_mode & 0o077:
            raise ValueError("ACME handoff signing home is not private to this release runner")
        config = transport.load_config(args.declaration)
        declared = renewal.config(renewal_path)
        readers = publisher.validate_config(json.loads(preview.read_text()), declared)
        renewal.Cluster(declared).get("namespace", declared["namespace"], declared["namespace_uid"])
        by_address = {row["address"]: row for row in config["listeners"] if row["port"] == 53}
        by_listener = {row["listener"]: row for row in config["acme_handoff"]["predecessors"]}
        readers = publisher.validate_config({**readers, "readers": [
            {**item, "public_service": by_address[item["address"]]["name"],
             "public_service_uid": by_listener[by_address[item["address"]]["name"]]["service_uid"]}
            for item in readers["readers"]]}, declared, active=True)

        def fence():
            renewal.fence(preview, args.revision)
            subprocess.run(["python3", "-m", "scripts.verify_dns_configuration_revision",
                            args.revision, "FETCH_HEAD", "transport"], check=True, timeout=15)

        def save(state):
            state["revision"] = args.revision
            args.evidence.write_text(json.dumps(state, sort_keys=True) + "\n")

        with (args.home / ".renewal.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            switch(config, readers, transport.read_observation_declaration(policy_path), args.home / "signer",
                   args.verifier, fence, save, apply=args.apply)
    except (ValueError, OSError, RuntimeError, subprocess.SubprocessError, renewal.RenewalError) as error:
        parser.exit(1, f"ACME DNS handoff: {error}\n")
    except (KeyError, TypeError, AttributeError):
        parser.exit(1, "ACME DNS handoff rejected malformed declaration or runtime evidence\n")


if __name__ == "__main__":
    main()
