#!/usr/bin/env python3
"""Report Go verification impact without modifying or authorizing the release gate."""

from __future__ import annotations

import argparse
from collections import defaultdict, deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

from scripts import prepush


# In addition to Go and embed inputs, cmd/go owns these inputs through the
# active build constraints. An input absent from a profile is not assumed safe.
SOURCE = (
    "GoFiles", "CgoFiles", "EmbedFiles", "CFiles", "CXXFiles", "MFiles", "HFiles",
    "FFiles", "SFiles", "SwigFiles", "SwigCXXFiles", "SysoFiles",
)
TEST = ("TestGoFiles", "XTestGoFiles", "TestEmbedFiles", "XTestEmbedFiles")
TEST_EMBED_PATTERNS = ("TestEmbedPatterns", "XTestEmbedPatterns")
FIELDS = (
    "Dir", "ImportPath", "Incomplete", "Error", "DepsErrors",
    "Imports", "TestImports", "XTestImports", *SOURCE, *TEST, *TEST_EMBED_PATTERNS,
)
ENV_FIELDS = ("GOVERSION", "GOOS", "GOARCH", "CGO_ENABLED", "GOFLAGS")
ARTIFACT_PROFILES = ("linux/amd64", "linux/arm64")

# Go's import graph does not see tests reading another package's source or
# executing a command. Keep those contracts as test edges, never build edges.
# An input not owned by Go (e.g. a runtime testdata read) still falls back.
SOURCE_READERS = {
    "cmd/fugue-declarative-release/main.go": "./internal/declarativerelease",
    "internal/edge/service.go": "./internal/platformsafety",
    "internal/edgegroupfront/service.go": "./internal/platformsafety",
    "internal/localpvsafety/host/localpv_unit.py": "./internal/localpvsafety/hostcontract",
    "internal/observability/pipeline.go": "./internal/platformsafety",
}
COMMAND_TEST_CONSUMERS = {
    "./cmd/fugue-backup-inventory-worker": "./internal/backupinventory",
    "./cmd/fugue-openapi-gen": "./internal/apispec",
    "./cmd/fugue-ssh-helper": "./internal/sshkube",
}
TEST_BINARY_CONSUMERS = {
    "./internal/sshexecutor": "./internal/sshkube",
}
# These contracts read every tracked file, including Go tests and sources
# with no import path to the checker. They do not affect runtime builds.
REPOSITORY_TEST_CONSUMERS = {"./internal/platformsafety", "./internal/releasesourceaudit"}
EDGE_GROUP_SOURCE_PREFIXES = ("internal/edge/", "internal/edgecontrol/", "internal/edgegroupfront/")
# These named guards scan non-test Go files under both source trees. Other
# tests in their packages still follow the Go dependency graph.
APPLICATION_SOURCE_TEST_CONSUMERS = {
    "./internal/backupusage": "TestProductionDoesNotAcquireTheSharedStoreInventoryWriter",
    "./internal/buildadmission": "TestOnlyControllerAdapterAcquiresBuilderAdmissionCheckpoints",
    "./internal/imagetracking": "TestTrackingWriteCapabilityIsWiredOnlyAtComposition",
    "./internal/localpvsafety/inventory": "TestLocalPVInventoryWritesStayOnTheirDomainPorts",
    "./internal/observationstorage/internal/edgequality": "TestEdgeQualityWritesStayOnTheirDomainPorts",
    "./internal/oomrightsizing": "TestOnlyAPIAdapterUsesOOMRightSizingWritePort",
    "./internal/releaseretirement": "TestOnlyControllerCompositionAcquiresReleaseRetirementWritePort",
    "./internal/resourcesizing": "TestOnlyAPIResourceSizingAdapterAcquiresAutomaticSizingPorts",
    "./internal/store/internal/apikeypg": "TestAPIKeySQLAndAdministrationStayInTheirDomain",
    "./internal/store/internal/appdomainpg": "TestAppDomainWritesStayInTheirRepository",
    "./internal/store/internal/appmailpg": "TestMailWritesHaveExplicitOwners",
    "./internal/store/internal/apprelease": "TestReleaseTablesStayInRepository",
    "./internal/store/internal/appsshidentity": "TestIdentityWritesHaveExplicitOwners",
    "./internal/store/internal/billingpausepg": "TestBillingPauseWritesStayInTheirRepository",
    "./internal/store/internal/edgeactivationpg": "TestEdgeActivationWritesStayInTheirRepository",
    "./internal/store/internal/edgenetwork": "TestEdgeNetworkWritesStayOnCollectionPorts",
    "./internal/store/internal/imagecache": "TestImageCacheSnapshotAndPlanSQLStayWithTheirRepository",
    "./internal/store/internal/machines": "TestMachineWritesStayOnDomainPorts",
    "./internal/store/internal/managedsshpg": "TestManagedSSHControlWritesStayInRepository",
    "./internal/store/internal/projectroutepg": "TestProjectRouteTableWritesStayInTheirRepository",
    "./internal/store/internal/qualityevidence": "TestQualityEvidenceWritesStayWithinExplicitOwners",
    "./internal/store/internal/runtimepg": "TestRuntimeWritesHaveExplicitOwners",
}
# A source dependency can sit beneath a large composition-root test package.
# Keep its domain contract tests as a first-class, name-scoped edge rather than
# paying to run unrelated root-package suites for every leaf implementation edit.
DEPENDENT_TEST_FILTERS = {
    ("./internal/backupusage/inventoryscan", "./internal/api"):
        r"^Test(BackupInventory|BackupUsage|MetricsReadCannotStartR2Work|InventorySeparatesDeclaredRepositoryBlocksFromArtifactObjects)",
}


def packages_from_stream(stream):
    decoder = json.JSONDecoder()
    cursor = 0
    packages = []
    while cursor < len(stream):
        if stream[cursor].isspace():
            cursor += 1
            continue
        package, cursor = decoder.raw_decode(stream, cursor)
        packages.append(package)
    return packages


def git_paths(base):
    # Disable rename detection: the old path is needed too. Unlike the legacy
    # gate, include deletions so stale graph edges cannot authorise a narrow plan.
    paths = prepush.nul_paths(["diff", "--no-renames", "--name-only", "-z", f"{base}...HEAD", "--"])
    paths.update(prepush.nul_paths(["diff", "--no-renames", "--name-only", "-z", "HEAD", "--"]))
    paths.update(prepush.nul_paths(["ls-files", "--others", "--exclude-standard", "-z", "--"]))
    return sorted(paths)


def snapshot(base):
    """Fingerprint the exact diff, including untracked input contents and links."""
    digest = hashlib.sha256()
    for command in (["rev-parse", base, "HEAD"], ["diff", "--binary", "HEAD", "--"]):
        digest.update(prepush.git_output(command))
        digest.update(b"\0")
    untracked = prepush.nul_paths(["ls-files", "--others", "--exclude-standard", "-z", "--"])
    for path in sorted(untracked):
        file = prepush.ROOT / path
        content = os.fsencode(os.readlink(file)) if file.is_symlink() else file.read_bytes()
        digest.update(path.encode("utf-8"))
        digest.update(b"\0")
        digest.update(hashlib.sha256(content).digest())
    return digest.hexdigest()


def commands_for(kind, packages):
    if not packages:
        return []
    flags = (["-o", os.devnull] if len(packages) == 1 else []) if kind == "build" else []
    return [["go", kind, *flags, *sorted(packages)]]


def test_commands_for(packages, filters):
    selected = set(packages)
    filtered = selected & set(filters)
    commands = commands_for("test", selected - filtered)
    commands.extend(["go", "test", "-run", filters[package], package] for package in sorted(filtered))
    return commands


def test_scopes(commands):
    """Index package coverage for the Go test forms emitted by both selectors."""
    scopes = defaultdict(set)
    for command in commands:
        if command[:2] != ["go", "test"]:
            raise ValueError("invalid Go test command")
        packages = []
        pattern = None
        arguments = iter(command[2:])
        for argument in arguments:
            if argument == "-run":
                pattern = next(arguments, None)
                if not pattern:
                    raise ValueError("missing Go test filter")
            elif argument == "-count=1":
                continue
            elif argument.startswith("-"):
                raise ValueError("unrecognized Go test flag")
            else:
                packages.append(argument)
        for package in packages:
            scopes[package].add(pattern)
    return scopes


def omitted_legacy_packages(legacy, candidate):
    baseline = test_scopes(legacy)
    planned = test_scopes(candidate)
    # An unfiltered run covers every named test in the package. For two
    # filtered runs require identical expressions instead of guessing whether
    # different regular expressions select the same tests and subtests.
    return sorted(package for package, filters in baseline.items()
                  if None not in planned[package] and not filters <= planned[package])


def full(reason):
    return {
        "scope": "full", "reason": reason,
        "goRuntimeOwner": None,
        "goTests": [["go", "test", "-count=1", "./..."]], "goBuilds": [["go", "build", "./..."]],
    }


def application_source_changed(paths):
    return any(path.startswith(("internal/", "cmd/")) and path.endswith(".go")
               and not path.endswith("_test.go") and "testdata" not in path.split("/")[:-1]
               for path in paths)


def guard_command(guards, packages):
    names = sorted(re.escape(guards[package]) for package in packages)
    return ["go", "test", "-count=1", "-run", "^(" + "|".join(names) + ")$", *sorted(packages)]


def check_source_guards(base):
    # These tests inspect source files. A package may separately need real SQL.
    if application_source_changed(git_paths(base)):
        guards = APPLICATION_SOURCE_TEST_CONSUMERS
        subprocess.run(guard_command(guards, guards.keys()), check=True, cwd=prepush.ROOT)


@dataclass(frozen=True)
class GoImpact:
    labels: dict[str, str]
    owners: set[str]
    runtime_edits: set[str]
    compiled: set[str]
    test_packages: set[str]
    implicit_tests: set[str]


def go_impact(paths, packages, root, *, repository_tests=()):
    """Resolve all changed owners in one graph before applying job-specific test filters."""
    if not paths:
        raise ValueError("no diff to classify")
    if not packages or any(p.get("Incomplete") or p.get("Error") or p.get("DepsErrors") for p in packages):
        raise ValueError("Go package graph is unavailable or incomplete")

    owners = defaultdict(set)
    labels = {}
    reverse_runtime = defaultdict(set)
    reverse_test = defaultdict(set)
    checkout = Path(root).resolve()
    for p in packages:
        # go list has no canonical package variant suffix without -test; test
        # imports are explicitly included, but never affect runtime builds.
        name = p["ImportPath"]
        # macOS Go reports the real directory even when the checkout was
        # reached through a symlink (including /var -> /private/var).
        directory = Path(p["Dir"]).resolve().relative_to(checkout)
        labels[name] = "." if directory == Path(".") else "./" + directory.as_posix()
        for fields, is_source in ((SOURCE, True), (TEST, False)):
            for field in fields:
                for filename in p.get(field, ()):
                    owners[(directory / filename).as_posix()].add((name, is_source))
        # Without -test, cmd/go reports test embed patterns but does not
        # expand them. Recognize only exact, present files; a glob, directory,
        # symlink, or deleted input must still take the full fallback.
        for field in TEST_EMBED_PATTERNS:
            for pattern in p.get(field, ()):
                if re.search(r"[\\*?\[\]:]", pattern) or not pattern:
                    continue
                relative = Path(pattern)
                if relative.is_absolute() or pattern != relative.as_posix() or ".." in relative.parts:
                    continue
                candidate = directory / relative
                file = checkout / candidate
                if file.is_file() and file.resolve() == file:
                    owners[candidate.as_posix()].add((name, False))
        for dependency in p.get("Imports", ()):
            reverse_runtime[dependency].add(name)
        for dependency in (*p.get("TestImports", ()), *p.get("XTestImports", ())):
            reverse_test[dependency].add(name)

    runtime_edits, test_edits = set(), set()
    for path in paths:
        if not owners[path]:
            raise ValueError(f"{path} has no owner in the current Go graph")
        for name, is_source in owners[path]:
            (runtime_edits if is_source else test_edits).add(name)

    compiled = set(runtime_edits)
    queue = deque(runtime_edits)
    while queue:
        for dependent in reverse_runtime[queue.popleft()] - compiled:
            compiled.add(dependent)
            queue.append(dependent)

    tests = compiled | test_edits
    for name in compiled:
        tests.update(reverse_test[name])
    implicit_tests = set(repository_tests)
    implicit_tests.update(SOURCE_READERS[path] for path in paths if path in SOURCE_READERS)
    if any(path.startswith(EDGE_GROUP_SOURCE_PREFIXES) and path.endswith(".go") and not path.endswith("_test.go")
           for path in paths):
        implicit_tests.add("./internal/declarativerelease")
    implicit_tests.update(
        COMMAND_TEST_CONSUMERS[labels[name]]
        for name in compiled if labels[name] in COMMAND_TEST_CONSUMERS
    )
    # The executable contains the owner's tests as well as its runtime code.
    # A test-only edit or one of its test imports can change the fixture.
    implicit_tests.update(
        TEST_BINARY_CONSUMERS[labels[name]]
        for name in tests if labels[name] in TEST_BINARY_CONSUMERS
    )
    if implicit_tests - set(labels.values()):
        raise ValueError("declared implicit test consumer is missing from the Go graph")
    return GoImpact(labels, runtime_edits | test_edits, runtime_edits, compiled,
                    {labels[name] for name in tests}, implicit_tests)


def select(paths, packages, root, *, repository_tests=(), application_source_tests=None):
    try:
        impact = go_impact(paths, packages, root, repository_tests=repository_tests)
    except ValueError as error:
        return full(str(error))
    if len(impact.owners) > 1:
        return full("change touches multiple package owners")
    source_guards = {}
    if application_source_changed(paths):
        source_guards = application_source_tests or {}
    if source_guards.keys() - set(impact.labels.values()):
        return full("declared implicit test consumer is missing from the Go graph")
    runtime_edits, labels = impact.runtime_edits, impact.labels
    # A normal dependency or a separate implicit edge retains the full suite.
    uncached_suites = impact.implicit_tests | (impact.test_packages & source_guards.keys())
    test_packages = impact.test_packages - uncached_suites
    package_filters = {}
    if runtime_edits:
        source = labels[next(iter(runtime_edits))]
        for (owner, dependent), pattern in DEPENDENT_TEST_FILTERS.items():
            if source == owner and dependent in test_packages:
                package_filters[dependent] = pattern
    test_commands = test_commands_for(test_packages, package_filters)
    if uncached_suites:
        # In particular, inputs read by a child process are not a reliable
        # cache key for the Go test that invokes it.
        test_commands.append(["go", "test", "-count=1", *sorted(uncached_suites)])
    guard_packages = source_guards.keys() - uncached_suites
    if guard_packages:
        test_commands.append(guard_command(source_guards, guard_packages))
    return {
        "scope": "dependency-closure" if runtime_edits else "test-only",
        "reason": "one package owner; Go imports and declared test inputs resolved",
        "goRuntimeOwner": labels[next(iter(runtime_edits))] if runtime_edits else None,
        "goTests": test_commands,
        "goBuilds": commands_for("build", {labels[name] for name in impact.compiled}),
    }


def graph_command():
    return ["go", "list", "-json=" + ",".join(FIELDS), "./..."]


def edge_event_scope(paths):
    """Only the loopback test and its private inputs may finish without release work."""
    lab = "tests/edge-event/"
    event = {p for p in paths if p.startswith(lab) or re.fullmatch(r"internal/edge/event_\w+_test\.go", p)}
    if not event:
        return "shared" if any(p.startswith("internal/edge/flow_") for p in paths) else ""
    if event != set(paths):
        return "shared"
    for path in event:
        file = prepush.ROOT / path
        if not file.is_file() or file.resolve() != file:
            return "shared"
    # Check test imports, embedded resources and reverse consumers on both
    # shipping platforms. Keep the normal gates for any unclassified file.
    inputs = event - {lab + name for name in ("build.sh", "fugue_body.c", "qualify.sh")}
    inputs.add(lab + "assets/event_meter.lua")
    for profile in ARTIFACT_PROFILES:
        system, arch = profile.split("/")
        env = dict(os.environ, GOOS=system, GOARCH=arch, CGO_ENABLED="0")
        stream = subprocess.check_output(graph_command(), cwd=prepush.ROOT, env=env, text=True)
        try:
            result = go_impact(inputs, packages_from_stream(stream), prepush.ROOT)
        except ValueError as exc:
            print(f"Unresolved qualification dependency for {profile}: {exc}", file=sys.stderr)
            return "shared"
        if (result.compiled != {"fugue/tests/edge-event/assets"} or result.implicit_tests or
                result.test_packages != {"./internal/edge", "./tests/edge-event/assets"}):
            raise ValueError(f"Edge qualification escaped its test boundary on {profile}")
        print(f"{profile} Edge qualification affects {sorted(result.test_packages)}", file=sys.stderr)
    return "isolated"


def changed_sources(base):
    paths = git_paths(base)
    legacy_paths = prepush.changed_files(base)
    legacy = prepush.affected_test_commands(base, legacy_paths)
    declarative_engine_changed, declarative_data_changed = prepush.declarative_changes(legacy_paths)
    if declarative_engine_changed:
        legacy = prepush.without_dedicated_declarative_tests(legacy)
    declarative = prepush.declarative_test_command(declarative_engine_changed, declarative_data_changed)
    if declarative:
        legacy.append(declarative)
    return {
        "baseCommit": prepush.git_output(["rev-parse", base]).decode("ascii").strip(),
        "sourceCommit": prepush.git_output(["rev-parse", "HEAD"]).decode("ascii").strip(),
        "paths": paths,
        "legacyTestCommands": legacy,
    }


def report_from_sources(sources, *, target=None):
    started = time.monotonic()
    try:
        command = graph_command()
        if target:
            # These profiles mirror the CGO-disabled component container
            # builds. Do not mutate the environment of the release gate.
            goos, goarch = target.split("/")
            command = ["env", f"GOOS={goos}", f"GOARCH={goarch}", "CGO_ENABLED=0", *command]
        status, output = prepush.run(command, 12)
        plan = select(
            sources["paths"], packages_from_stream(output) if not status else [], prepush.ROOT,
            repository_tests=REPOSITORY_TEST_CONSUMERS,
            application_source_tests=APPLICATION_SOURCE_TEST_CONSUMERS,
        )
        missing = (
            omitted_legacy_packages(sources["legacyTestCommands"], plan["goTests"])
            if plan["scope"] != "full" else []
        )
    except (OSError, TypeError, ValueError, KeyError):
        plan = full("Go package graph could not be read")
        missing = []
    if missing:
        plan = full("candidate would omit existing Go tests")
    return {
        "apiVersion": "prepush.fugue.dev/shadow-v1", "kind": "GoVerificationSelection",
        "gate": "report-only", **sources, "omittedLegacyPackagesBeforeFallback": missing,
        "legacyBuildCommands": [prepush.FULL_BUILD],
        "elapsedMs": round((time.monotonic() - started) * 1000), **plan,
    }


def report(base, *, target=None):
    started = time.monotonic()
    plan = report_from_sources(changed_sources(base), target=target)
    return {**plan, "elapsedMs": round((time.monotonic() - started) * 1000)}


def compare_targets(base, targets):
    """Compare plans; no target commands are executed and none can authorize a push."""
    base = prepush.git_output(["rev-parse", "--verify", f"{base}^{{commit}}"]).decode("ascii").strip()
    initial = snapshot(base)
    status, output = prepush.run(["go", "env", "-json", *ENV_FIELDS], 12)
    if status != 0:
        raise RuntimeError("native Go build profile is unavailable")
    native_env = json.loads(output)
    if not isinstance(native_env, dict) or not all(key in native_env for key in ENV_FIELDS):
        raise RuntimeError("native Go build profile is incomplete")
    sources = changed_sources(base)
    unique_targets = list(dict.fromkeys(targets))
    with ThreadPoolExecutor(max_workers=min(3, 1 + len(unique_targets))) as executor:
        native_graph = executor.submit(report_from_sources, sources)
        target_graphs = [executor.submit(report_from_sources, sources, target=target) for target in unique_targets]
        native = native_graph.result()
        candidates = [graph.result() for graph in target_graphs]
    comparisons = []
    for target, candidate in zip(unique_targets, candidates, strict=True):
        goos, goarch = target.split("/")
        differences = [key for key in (
            "scope", "goRuntimeOwner", "goTests", "goBuilds", "omittedLegacyPackagesBeforeFallback",
        ) if candidate[key] != native[key]]
        comparisons.append({
            "profile": {**native_env, "GOOS": goos, "GOARCH": goarch, "CGO_ENABLED": "0"},
            "selection": candidate,
            "differencesFromNative": differences,
        })
    if snapshot(base) != initial:
        raise RuntimeError("source changed during target comparison; discard the plans")
    if native["scope"] == "full" or any(
        row["selection"]["scope"] == "full" or row["differencesFromNative"] for row in comparisons
    ):
        disposition = "full-verification-required"
    else:
        disposition = "same-selection-across-requested-profiles"
    return {
        "apiVersion": "prepush.fugue.dev/target-comparison-v1",
        "kind": "GoVerificationTargetComparison",
        "gate": "report-only",
        "productionAuthorization": False,
        "sourceSnapshot": initial,
        "native": {"profile": native_env, "selection": native},
        "comparisons": comparisons,
        "disposition": disposition,
    }


def selection_from_comparison(comparison):
    native = comparison["native"]["selection"]
    if comparison["disposition"] != "same-selection-across-requested-profiles" and native["scope"] != "full":
        return {**native, **full("native and artifact target selections require wider verification")}
    return native


def conservative_report(base):
    """Time and enforce target agreement for a non-authorizing replay."""
    started = time.monotonic()
    result = selection_from_comparison(compare_targets(base, ARTIFACT_PROFILES))
    return {**result, "elapsedMs": round((time.monotonic() - started) * 1000)}


def parse_target(value):
    if not re.fullmatch(r"[a-z0-9]+/[a-z0-9]+", value):
        raise argparse.ArgumentTypeError("target must be a GOOS/GOARCH pair, e.g. linux/amd64")
    return value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", help="exact base ref (defaults to PREPUSH_BASE_REF or HEAD)")
    parser.add_argument(
        "--compare-target", action="append", default=[], type=parse_target,
        help="compare the native plan with a CGO-disabled GOOS/GOARCH graph; repeat to add targets",
    )
    options = parser.parse_args()
    try:
        base = options.base or prepush.resolve_base()
        result = compare_targets(base, options.compare_target) if options.compare_target else report(base)
    except (OSError, ValueError, subprocess.CalledProcessError, RuntimeError) as err:
        parser.exit(2, f"shadow report unavailable: {err}\n")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
