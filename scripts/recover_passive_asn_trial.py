"""Revoke one prior Actions comparison using its historical capability inputs."""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
from urllib.request import Request, urlopen

from scripts import deploy_passive_asn_enrollment as issuer
from scripts import passive_asn_comparison_trial as comparison
from scripts import passive_asn_inventory_release as inventory
from scripts import passive_asn_trial_journal as journal
from scripts import select_passive_asn_trial_preflight as select
from scripts.prepare_passive_asn_comparison_issuer import git_json
from scripts.prepare_passive_asn_comparison_worker_binding import RUN
from scripts.prepare_passive_asn_trial import WORKER
from scripts.provision_observation_worker_database import ProvisionError
from scripts.verify_observation_writer_handoff import COMMIT, matches


def require_provenance(run, revision, run_id, repository):
    if (run.get("id") != int(run_id) or run.get("run_attempt") != 1
            or run.get("head_sha") != revision or run.get("event") != "push" or run.get("head_branch") != "main"
            or run.get("path") != ".github/workflows/ci.yml"
            or (run.get("repository") or {}).get("full_name") != repository
            or (run.get("head_repository") or {}).get("full_name") != repository):
        raise ProvisionError("Passive ASN recovery does not identify the original production workflow attempt")


def recover(revision, run_id, *, read_git=git_json, provision_factory=issuer.EnrollmentProvision):
    if not matches(revision, COMMIT) or not matches(run_id, RUN):
        raise ProvisionError("Passive ASN recovery needs the exact prior revision and Actions run")
    select.comparison_request(read_git(revision, Path(select.COMPARISON)), select.COMPARISON_SCHEMA)
    provision = provision_factory(read_git(revision, WORKER / "database.json"))
    enrollment = read_git(revision, issuer.BASE / "enrollment-observation.json")
    dns_nodes = read_git(revision, WORKER / "comparison-stage.json")["dnsNodes"]
    grants = inventory.InventoryRelease(provision, enrollment, dns_nodes, revision)
    attempt = run_id + "/1"
    custody = comparison.TrialCustody(provision, grants, journal.TrialJournal(grants, attempt))
    return {"trialRevision": revision, "runAttempt": attempt, "revoked": custody.recover()}


def read_run(repository, run_id, token):
    request = Request(f"https://api.github.com/repos/{repository}/actions/runs/{run_id}/attempts/1",
                      headers={"Authorization": "Bearer " + token, "Accept": "application/vnd.github+json"})
    with urlopen(request, timeout=15) as response:
        body = response.read(1024 * 1024 + 1)
    if len(body) > 1024 * 1024:
        raise ProvisionError("Passive ASN recovery provenance response exceeds the size limit")
    return json.loads(body)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("revision")
    parser.add_argument("run")
    args = parser.parse_args()
    repository, token = os.environ.get("GITHUB_REPOSITORY", ""), os.environ.get("GH_TOKEN")
    if (not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repository) or not token
            or not matches(args.revision, COMMIT) or not matches(args.run, RUN)):
        parser.error("authenticated repository context and exact prior trial are required")
    try:
        require_provenance(read_run(repository, args.run, token), args.revision, args.run, repository)
        print(json.dumps(recover(args.revision, args.run), sort_keys=True))
    except ProvisionError as exc:
        parser.exit(1, f"Passive ASN recovery refused: {exc}\n")
    except (AttributeError, KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError):
        parser.exit(1, "Passive ASN recovery evidence is unavailable or malformed\n")


if __name__ == "__main__":
    main()
