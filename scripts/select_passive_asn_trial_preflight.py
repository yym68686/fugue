"""Select one independently declared read-only Passive ASN preflight."""

import argparse
import json
from pathlib import Path
import subprocess

from scripts.prepare_passive_asn_comparison_worker_binding import RUN, load_declaration
from scripts.provision_observation_worker_database import ProvisionError
from scripts.verify_observation_writer_handoff import COMMIT, matches


DECLARATION = "deploy/environments/production/passive-asn-trial/preflight.json"
COMPARISON = "deploy/environments/production/passive-asn-trial/comparison.json"
RECOVERY = "deploy/environments/production/passive-asn-trial/recovery.json"
BINDING = "deploy/releases/observation-identity/comparison-worker-binding.json"


def git(*args):
    return subprocess.check_output(["git", *args], text=True, timeout=20, stderr=subprocess.DEVNULL)


def request(before, revision, path, *, read_git=git):
    if not matches(before, COMMIT) or not matches(revision, COMMIT):
        raise ProvisionError("expected exact Passive ASN preflight push revisions")
    changed = read_git("diff", "--name-only", before, revision, "--", path).splitlines()
    if not changed:
        return None
    if (read_git("rev-list", "--parents", "-n", "1", revision).split() != [revision, before]
            or read_git("diff", "--name-only", "--no-renames", before, revision).splitlines() != [path]):
        raise ProvisionError("Passive ASN preflight requires a declaration-only push with one parent")
    declaration = Path(path)
    if (read_git("rev-parse", "HEAD").strip() != revision
            or declaration.is_symlink() or not declaration.is_file()):
        raise ProvisionError("Passive ASN preflight declaration must be a regular file on the exact checkout")
    raw = json.loads(read_git("show", f"{revision}:{path}"))
    if json.loads(declaration.read_text()) != raw:
        raise ProvisionError("invalid exact Passive ASN preflight inputs")
    return raw


def comparison_request(raw, schema):
    if (not isinstance(raw, dict) or raw.keys() != {"schema", "issuerRevision", "issuerRun", "attempt"}
            or raw["schema"] != schema or not matches(raw["issuerRevision"], COMMIT)
            or not matches(raw["issuerRun"], RUN) or type(raw["attempt"]) is not int or not 1 <= raw["attempt"] <= 100):
        raise ProvisionError("invalid exact Passive ASN preflight inputs")
    return raw


COMPARISON_SCHEMA = "fugue.passive-asn-production-comparison/v1"


def select(before, revision, *, latest=None, mode="preflight", read_git=git):
    path = {"preflight": DECLARATION, "comparison": COMPARISON, "recovery": RECOVERY}[mode]
    raw = request(before, revision, path, read_git=read_git)
    if raw is None:
        return {}
    if mode == "recovery":
        if (not isinstance(raw, dict) or raw.keys() != {"schema", "trialRevision", "trialRun"}
                or raw["schema"] != "fugue.passive-asn-production-recovery/v1"
                or not matches(raw["trialRun"], RUN) or not matches(raw["trialRevision"], COMMIT)
                or read_git("merge-base", raw["trialRevision"], before).strip() != raw["trialRevision"]):
            raise ProvisionError("Passive ASN recovery does not name an exact prior trial")
        return {key: raw[key] for key in ("trialRevision", "trialRun")}

    comparison_request(raw, COMPARISON_SCHEMA if mode == "comparison" else "fugue.passive-asn-trial-preflight/v1")
    binding = load_declaration(json.loads(read_git("show", f"{revision}:{BINDING}")))
    for deployed in (raw["issuerRevision"], binding["workerRevision"]):
        if read_git("merge-base", deployed, before).strip() != deployed:
            raise ProvisionError("Passive ASN preflight component is not in the prior main history")
    if latest is not None:
        declarations = (path, RECOVERY) if mode == "comparison" else (path,)
        if (latest != "origin/main" or read_git("merge-base", revision, latest).strip() != revision
                or read_git("diff", "--name-only", revision, latest, "--",
                            *declarations, ".github/actions/observe-passive-asn-trial", ".github/workflows/ci.yml",
                            ".github/actions/recover-passive-asn-trial",
                            "deploy/releases/observation-worker", "deploy/releases/observation-identity",
                            "scripts", "internal/schemamigrate/passive_asn_worker.sql")):
            raise ProvisionError("Passive ASN preflight inputs changed on main")
    return {"issuerRevision": raw["issuerRevision"], "issuerRun": raw["issuerRun"],
            **{key: binding[key] for key in ("stageRun", "stageAttempt", "workerRevision")}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before")
    parser.add_argument("revision")
    parser.add_argument("--latest")
    parser.add_argument("--mode", choices=("preflight", "comparison", "recovery"), default="preflight")
    args = parser.parse_args()
    try:
        for key, value in select(args.before, args.revision, latest=args.latest, mode=args.mode).items():
            print(f"{key}={value}")
    except ProvisionError as exc:
        parser.exit(1, f"Passive ASN preflight selection refused: {exc}\n")
    except (OSError, ValueError, subprocess.SubprocessError):
        parser.exit(1, "Passive ASN preflight selection evidence is missing or malformed\n")


if __name__ == "__main__":
    main()
