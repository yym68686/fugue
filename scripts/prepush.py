#!/usr/bin/env python3
"""Bounded local/CI pre-push gate with one canonical JSON receipt."""

from __future__ import annotations

import concurrent.futures
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile
import threading
import time


ROOT = Path(__file__).resolve().parent.parent
DEFAULT_TIMEOUT_SECONDS = 55.0
DEFAULT_MAX_ELAPSED_SECONDS = 60.0
MAX_CONFIGURED_TIMEOUT_SECONDS = 360.0
MAX_CONFIGURED_ELAPSED_SECONDS = 360.0
MAX_SHADOW_FULL_TIMEOUT_SECONDS = 600
GO_TASK_CONCURRENCY = 2
# Link every command. The gate discards the binaries, so generating DWARF
# here only competes with tests. Packaging keeps its own build flags.
FULL_BUILD = ["go", "build", "-p", "4", "-ldflags=-w", "./..."]
SERIAL_WARM_TEST_PACKAGES = {"./internal/api"}
# Start the measured slow full suites before short jobs can fill the Go slots.
FULL_TEST_PACKAGE_PRIORITY = {
    "./internal/api": 0,
    "./internal/controller": 1,
    "./internal/store": 2,
}
LOCALPV_HOST_DIR = "internal/localpvsafety/host"
LOCALPV_BOOT_SOURCES = {
    f"{LOCALPV_HOST_DIR}/localpv_unit.py": "internal/api/localpv_unit.py",
    f"{LOCALPV_HOST_DIR}/localpv_unit.go": "internal/api/localpv_unit.go",
}
LOCALPV_HOST_CONTRACT_INPUTS = {
    "scripts/prepare_fugue_lvm_localpv_node.sh",
    f"{LOCALPV_HOST_DIR}/localpv_unit.py",
}
LOCALPV_RENDERER_TEST_INPUTS = {
    f"{LOCALPV_HOST_DIR}/localpv_unit.py",
    f"{LOCALPV_HOST_DIR}/test_localpv_unit.py",
}
DECLARATIVE_TEST_PACKAGES = {
    "./cmd/fugue-declarative-release",
    "./internal/declarativerelease",
    "./internal/releasesourceaudit",
}
DECLARATIVE_DATA_TEST_PATTERN = (
    "^(TestProductionRegistryNamesEveryRuntimeLane|"
    "TestThirdEdgeGroupIsPureDataAndPlansIndependently|"
    "TestSharedEdgeWorkerManifestRollsOneGroupPerIntent)$"
)
TEST_HUNK_RE = re.compile(
    r"^@@ -\d+(?:,\d+)? \+\d+(?:,\d+)? @@ func "
    r"(Test(?:[A-Z0-9_][A-Za-z0-9_]*)?)\("
)
FAILURE_OUTPUT_MARKER_RE = re.compile(
    r"(?:--- FAIL:|panic:|fatal error:|DATA RACE|^FAIL(?:\s|$)|"
    r"command exceeded|deadline exceeded|signal:|exit status)",
    re.MULTILINE,
)
FAILURE_OUTPUT_LIMIT = 12000


def run(command: list[str], timeout: float | None) -> tuple[int, str]:
    own_session = os.name == "posix"
    try:
        process = subprocess.Popen(
            command,
            cwd=ROOT,
            env=command_env(),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            start_new_session=own_session,
        )
    except OSError as exc:
        return 1, f"cannot start {command[0]}: {exc}\n"
    with process:
        try:
            output, _ = process.communicate(timeout=None if timeout is None else max(0.1, timeout))
            return process.returncode, output
        except subprocess.TimeoutExpired as exc:
            # Go drivers start compiler, linker, and test processes. They
            # must release CPU and cache resources at the same deadline.
            try:
                if own_session:
                    os.killpg(process.pid, signal.SIGKILL)
                else:
                    process.kill()
            except ProcessLookupError:
                pass
            output = exc.output
            if isinstance(output, bytes):
                output = output.decode("utf-8", "replace")
            return 124, (output or "") + f"\ncommand exceeded {timeout:.1f}s\n"


def command_env() -> dict[str, str]:
    return os.environ.copy()


def bounded_failure_output(output: str, limit: int = FAILURE_OUTPUT_LIMIT) -> str:
    if len(output) <= limit:
        return output

    lines = output.splitlines(keepends=True)
    context_lines: set[int] = set()
    for index, line in enumerate(lines):
        if FAILURE_OUTPUT_MARKER_RE.search(line):
            context_lines.update(range(max(0, index - 2), min(len(lines), index + 8)))
    context = "".join(lines[index] for index in sorted(context_lines))

    head_budget = limit // 6
    tail_budget = limit // 6
    context_budget = limit - head_budget - tail_budget - 96
    return (
        "--- output head ---\n"
        + output[:head_budget]
        + "\n--- failure context ---\n"
        + context[:context_budget]
        + "\n--- output tail ---\n"
        + output[-tail_budget:]
    )


def task_timeout_seconds(name: str, remaining: float | None) -> float | None:
    return remaining


def time_remaining(deadline: float | None, now: float) -> float | None:
    return None if deadline is None else max(0.0, deadline - now)


def elapsed_timeout_seconds(check_names: set[str]) -> float:
    raw = os.environ.get("PREPUSH_MAX_ELAPSED_SECONDS", "").strip()
    if not raw:
        return DEFAULT_MAX_ELAPSED_SECONDS
    try:
        value = float(raw)
    except ValueError as exc:
        raise SystemExit("PREPUSH_MAX_ELAPSED_SECONDS must be numeric") from exc
    if value <= 0 or value > MAX_CONFIGURED_ELAPSED_SECONDS:
        raise SystemExit(
            "PREPUSH_MAX_ELAPSED_SECONDS must be greater than zero and at most 360"
        )
    return value


def elapsed_timeout_exceeded(check_names: set[str], elapsed_ms: int) -> bool:
    limit_ms = round(elapsed_timeout_seconds(check_names) * 1000)
    return elapsed_ms >= limit_ms


def git_output(arguments: list[str]) -> bytes:
    return subprocess.check_output(["git", *arguments], cwd=ROOT)


def resolve_base() -> str:
    requested = os.environ.get("PREPUSH_BASE_REF", "").strip()
    candidates = [requested] if requested else []
    candidates.extend(["HEAD", "HEAD^"])
    for candidate in candidates:
        if not candidate:
            continue
        result = subprocess.run(
            ["git", "rev-parse", "--verify", f"{candidate}^{{commit}}"],
            cwd=ROOT,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            check=False,
        )
        if result.returncode == 0:
            return candidate
    raise RuntimeError("no usable pre-push base commit")


def nul_paths(arguments: list[str]) -> set[str]:
    output = git_output(arguments)
    return {item.decode("utf-8") for item in output.split(b"\0") if item}


def changed_files(base: str) -> list[str]:
    paths: set[str] = set()
    if git_output(["rev-parse", base]).strip() != git_output(["rev-parse", "HEAD"]).strip():
        paths.update(nul_paths(["diff", "--name-only", "-z", "--diff-filter=ACMRTUXB", f"{base}...HEAD", "--"]))
    paths.update(nul_paths(["diff", "--name-only", "-z", "--diff-filter=ACMRTUXB", "HEAD", "--"]))
    paths.update(nul_paths(["ls-files", "--others", "--exclude-standard", "-z", "--"]))
    return sorted(paths)


def deployment_data(path: str) -> bool:
    # Go can embed descendants of its package only. An ancestor with Go
    # sources invalidates this shortcut, including platform-specific files.
    if not path.startswith(("deploy/releases/", "deploy/environments/production/")):
        return False
    if not path.endswith(".json"):
        return False
    file = ROOT / path
    if file.is_symlink() or not file.is_file():
        return False
    for parent in file.parents:
        if parent.is_symlink() or any(parent.glob("*.go")):
            return False
        if parent == ROOT:
            return True
    return False


def declaration_only(base: str) -> bool:
    """Prove a clean, nonempty data-only commit without relying on the filtered test diff."""
    if not base or base == "HEAD" or os.environ.get("GITHUB_REF_TYPE") == "tag":
        return False
    try:
        if git_output(["status", "--porcelain=v1", "-z", "--untracked-files=normal"]):
            return False
        diff = git_output(["diff", "--name-status", "--no-renames", "-z", f"{base}...HEAD", "--"])
        fields = diff.decode().split("\0")
        if len(fields) < 3 or fields[-1] or len(fields) % 2 != 1:
            return False
        return all(status in ("A", "M") and deployment_data(path)
                   for status, path in zip(fields[::2], fields[1::2]))
    except (OSError, UnicodeError, subprocess.SubprocessError):
        return False


def root_module_go_file(name: str) -> bool:
    """Match the same module boundary as the root `go build ./...`.

    Nested modules have their own toolchain/dependencies and isolated CI gate;
    passing their directories to the root Go command is not a valid Go check.
    The full `make test` also runs the independent-module verification target.
    """
    if not name.endswith(".go"):
        return False
    for parent in (ROOT / name).parents:
        if parent == ROOT:
            return True
        if (parent / "go.mod").is_file():
            return False
    return False


def affected_packages(paths: list[str]) -> list[str]:
    packages = set()
    for name in paths:
        if not root_module_go_file(name):
            continue
        parent = Path(name).parent.as_posix()
        packages.add("." if parent == "." else f"./{parent}")
    return sorted(packages)


def unified_diff_for_path(base: str, name: str) -> bytes:
    output = bytearray()
    if git_output(["rev-parse", base]).strip() != git_output(["rev-parse", "HEAD"]).strip():
        output.extend(git_output(["diff", "--unified=0", "--no-ext-diff", f"{base}...HEAD", "--", name]))
    output.extend(git_output(["diff", "--unified=0", "--no-ext-diff", "HEAD", "--", name]))
    return bytes(output)


def exact_test_names_from_diff(diff: bytes) -> set[str] | None:
    headers = [line.decode("utf-8", "replace") for line in diff.splitlines() if line.startswith(b"@@")]
    if not headers:
        return None
    names = set()
    for header in headers:
        match = TEST_HUNK_RE.match(header)
        if match is None:
            return None
        names.add(match.group(1))
    return names or None


def affected_test_commands(base: str, paths: list[str]) -> list[list[str]]:
    package_files: dict[str, list[str]] = {}
    for name in paths:
        if not root_module_go_file(name):
            continue
        parent = Path(name).parent.as_posix()
        package = "." if parent == "." else f"./{parent}"
        package_files.setdefault(package, []).append(name)

    commands = []
    for package in sorted(package_files):
        files = package_files[package]
        if any(not name.endswith("_test.go") for name in files):
            commands.append(["go", "test", package])
            continue
        names = set()
        for name in files:
            selected = exact_test_names_from_diff(unified_diff_for_path(base, name))
            if selected is None:
                names.clear()
                break
            names.update(selected)
        if not names:
            commands.append(["go", "test", package])
            continue
        pattern = "^(" + "|".join(re.escape(name) for name in sorted(names)) + ")$"
        commands.append(["go", "test", package, "-run", pattern])
    return commands


def without_dedicated_declarative_tests(commands: list[list[str]]) -> list[list[str]]:
    return [
        command
        for command in commands
        if not (
            len(command) >= 3
            and command[:2] == ["go", "test"]
            and command[2] in DECLARATIVE_TEST_PACKAGES
        )
    ]


def warm_affected_tests_before_compile(commands: list[list[str]]) -> bool:
    return any(
        len(command) >= 3
        and command[:2] == ["go", "test"]
        and command[2] in SERIAL_WARM_TEST_PACKAGES
        for command in commands
    )


def test_command_priority(command: list[str]) -> int:
    if len(command) == 3 and command[:2] == ["go", "test"]:
        return FULL_TEST_PACKAGE_PRIORITY.get(command[2], len(FULL_TEST_PACKAGE_PRIORITY))
    return len(FULL_TEST_PACKAGE_PRIORITY)


def run_test_commands(
    commands: list[list[str]],
    deadline: float | None,
    go_slots: threading.BoundedSemaphore | None = None,
    *,
    prioritized: bool = True,
    shadow_timings: list[dict[str, object]] | None = None,
    primary_finished: threading.Event | None = None,
) -> tuple[int, str]:
    if not commands:
        return 0, ""
    results: list[tuple[int, str] | None] = [None] * len(commands)
    queued_at = time.monotonic() if shadow_timings is not None else None
    timings: dict[int, dict[str, object]] = {}

    slots = go_slots or threading.BoundedSemaphore(GO_TASK_CONCURRENCY)

    def execute(index: int, command: list[str]) -> tuple[int, int, str, dict[str, object] | None]:
        with slots:
            started = time.monotonic()
            remaining = time_remaining(deadline, started)
            if remaining == 0:
                status, output = 124, "pre-push deadline exceeded"
            else:
                status, output = run(command, remaining)
            timing = None if queued_at is None else {
                "command": command.copy(),
                "queueMs": round((started - queued_at) * 1000),
                "durationMs": round((time.monotonic() - started) * 1000) if remaining != 0 else 0,
                "status": "not-started" if remaining == 0 else (
                    "timeout" if status == 124 else "pass" if status == 0 else "fail"
                ),
            }
        if index == 0 and primary_finished is not None:
            primary_finished.set()
        return index, status, output, timing

    with concurrent.futures.ThreadPoolExecutor(
        max_workers=min(len(commands), GO_TASK_CONCURRENCY)
    ) as executor:
        # Prioritize execution, but keep the original order for failure reporting.
        indexed_commands = list(enumerate(commands))
        if prioritized:
            indexed_commands.sort(key=lambda pair: test_command_priority(pair[1]))
        futures = [executor.submit(execute, index, command) for index, command in indexed_commands]
        for future in concurrent.futures.as_completed(futures):
            index, status, output, timing = future.result()
            results[index] = (status, output)
            if timing is not None:
                timings[index] = timing

    if shadow_timings is not None:
        shadow_timings.extend(timings[index] for index in sorted(timings))

    failures = []
    for command, result in zip(commands, results):
        if result is None:
            failures.append((124, command, "affected test command result is missing"))
            continue
        status, output = result
        if status != 0:
            failures.append((status, command, output))
    if not failures:
        return 0, ""
    output = "\n".join(f"$ {' '.join(command)}\n{text}".rstrip() for _, command, text in failures)
    return failures[0][0], output


def diff_check(base: str, paths: list[str], timeout: float | None) -> tuple[int, str]:
    commands: list[list[str]] = []
    if git_output(["rev-parse", base]).strip() != git_output(["rev-parse", "HEAD"]).strip():
        commands.append(["git", "diff", "--check", f"{base}...HEAD", "--"])
    commands.append(["git", "diff", "--check", "HEAD", "--"])
    untracked = set(nul_paths(["ls-files", "--others", "--exclude-standard", "-z", "--"]))
    output = []
    for command in commands:
        status, text = run(command, timeout)
        if status != 0:
            return status, text
        output.append(text)
    for name in paths:
        if name not in untracked or not (ROOT / name).is_file():
            continue
        status, text = run(["git", "diff", "--no-index", "--check", "--", "/dev/null", name], timeout)
        if text.strip():
            return 1, text
        if status not in (0, 1):
            return status, text
    return 0, "".join(output)


def gofmt_check(files: list[str], timeout: float | None) -> tuple[int, str]:
    if not files:
        return 0, ""
    status, output = run(["gofmt", "-l", *files], timeout)
    if status != 0:
        return status, output
    if output.strip():
        return 1, "gofmt required for:\n" + output
    return 0, ""


def shell_syntax_check(paths: list[str], timeout: float | None) -> tuple[int, str]:
    scripts = [name for name in paths if name.endswith(".sh") and (ROOT / name).is_file()]
    for name in scripts:
        status, output = run(["bash", "-n", name], timeout)
        if status != 0:
            return status, output
    return 0, ""


def localpv_updater_generation_check(base: str, paths: list[str], timeout: float | None) -> tuple[int, str]:
    relevant = LOCALPV_BOOT_SOURCES.keys() & set(paths)
    changed = False
    for name in sorted(relevant):
        status, before = run(["git", "show", f"{base}:{name}"], timeout)
        if status != 0:
            # The runtime moved out of API without changing the emitted script.
            # Compare to the pre-move implementation when releasing across
            # that boundary; do not exempt later changes to either source.
            status, before = run(["git", "show", f"{base}:{LOCALPV_BOOT_SOURCES[name]}"], timeout)
            if status == 0 and name.endswith(".go"):
                before = before.replace("package api\n", "package host\n", 1).replace(
                    "func localPVUnitShellLibrary() string {",
                    "// BootUnitShellLibrary renders the LocalPV functions bundled by the node updater.\n"
                    "func BootUnitShellLibrary() string {",
                    1,
                )
        after = (ROOT / name).read_text() if (ROOT / name).exists() else ""
        if status != 0 or before != after:
            changed = True
    if not changed:
        return 0, ""
    status, before = run(["git", "show", f"{base}:internal/model/model.go"], timeout)
    if status != 0:
        return 1, "cannot verify the previous node-updater version"
    after = (ROOT / "internal/model/model.go").read_text()
    pattern = r'NodeUpdaterCurrentVersion\s*=\s*"v(\d+)"'
    old_version, new_version = re.search(pattern, before), re.search(pattern, after)
    if not old_version or not new_version or int(new_version[1]) <= int(old_version[1]):
        return 1, "LocalPV boot implementation changed: increment NodeUpdaterCurrentVersion so existing nodes receive it"
    return 0, ""


def helm_check(timeout: float | None) -> tuple[int, str]:
    deadline = None if timeout is None else time.monotonic() + timeout
    commands = [
        ["helm", "lint", "deploy/helm/fugue"],
        ["helm", "template", "fugue", "deploy/helm/fugue", "--namespace", "fugue-system"],
        [
            "helm", "template", "fugue", "deploy/helm/fugue", "--namespace", "fugue-system",
            "--values", "deploy/helm/fugue/values-production-ha.yaml",
        ],
    ]
    for command in commands:
        remaining = time_remaining(deadline, time.monotonic())
        if remaining == 0:
            return 124, "pre-push deadline exceeded"
        status, output = run(command, remaining)
        if status != 0:
            return status, output
    return 0, ""


def receipt_path() -> Path:
    configured = os.environ.get("PREPUSH_RECEIPT", "").strip()
    return Path(configured) if configured else Path(tempfile.gettempdir()) / "fugue-prepush-receipt.json"


def write_receipt(receipt: dict[str, object]) -> bytes:
    validate_json_value(receipt, "$")
    encoded = json.dumps(receipt, ensure_ascii=True, separators=(",", ":"), sort_keys=True).encode("ascii") + b"\n"
    decoded = json.loads(encoded)
    if not exact_json_types_equal(decoded, receipt):
        raise ValueError("pre-push receipt schema/type round-trip drifted")
    repeated = json.dumps(decoded, ensure_ascii=True, separators=(",", ":"), sort_keys=True).encode("ascii") + b"\n"
    if repeated != encoded:
        raise ValueError("pre-push receipt canonical JSON round-trip drifted")
    output = receipt_path().resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary = output.with_name(f".{output.name}.tmp-{os.getpid()}")
    with temporary.open("xb") as handle:
        os.chmod(temporary, 0o600)
        handle.write(encoded)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, output)
    return encoded


def validate_json_value(value: object, path: str) -> None:
    if value is None or type(value) in (str, int, bool):
        return
    if type(value) is list:
        for index, item in enumerate(value):
            validate_json_value(item, f"{path}[{index}]")
        return
    if type(value) is dict:
        for key, item in value.items():
            if type(key) is not str:
                raise TypeError(f"{path} has a non-string JSON object key")
            validate_json_value(item, f"{path}.{key}")
        return
    raise TypeError(f"{path} uses non-JSON runtime type {type(value).__name__}")


def exact_json_types_equal(left: object, right: object) -> bool:
    if type(left) is not type(right):
        return False
    if type(left) is dict:
        return left.keys() == right.keys() and all(exact_json_types_equal(left[key], right[key]) for key in left)
    if type(left) is list:
        return len(left) == len(right) and all(exact_json_types_equal(a, b) for a, b in zip(left, right))
    return left == right


def declarative_changes(paths: list[str]) -> tuple[bool, bool]:
    declarative_engine_changed = any(
        name.startswith(".github/workflows/")
        or name.startswith(".github/actions/deploy-declarative-component/")
        or name == "deploy/releases/components.json"
        or name == "deploy/releases/edge-groups.json"
        or name.startswith("cmd/fugue-declarative-release/")
        or name.startswith("internal/declarativerelease/")
        or name.startswith("internal/releasesourceaudit/")
        for name in paths
    )
    declarative_data_changed = any(
        name.startswith("deploy/releases/")
        and name not in {"deploy/releases/components.json", "deploy/releases/edge-groups.json"}
        for name in paths
    )
    return declarative_engine_changed, declarative_data_changed


def declarative_test_command(engine: bool, data: bool) -> list[str] | None:
    if engine:
        return ["go", "test", "./internal/declarativerelease", "./cmd/fugue-declarative-release", "./internal/releasesourceaudit"]
    if data:
        return ["go", "test", "./internal/declarativerelease", "-run", DECLARATIVE_DATA_TEST_PATTERN]
    return None


def main() -> int:
    # The only receipt-producing entrypoint always uses the production policy.
    return _run_gate()


def test_archive_command(build: list[str], tests: list[list[str]]) -> list[str]:
    packages = {arg for command in (build, *tests) for arg in command[2:]
                if arg == "." or arg.startswith("./")}
    return ["go", "list", "-export", "-test", *sorted(packages)]


def _run_gate(*, shadow_select=None, shadow_result=None, shadow_build_first=False,
              shadow_full_timeout=None, shadow_test_first=False, shadow_owner_first=False,
              shadow_primary_tests_first=False, shadow_exports_first=False,
              shadow_test_exports_first=False, local_unbounded=False) -> int:
    ordering = (shadow_build_first, shadow_test_first, shadow_owner_first,
                shadow_primary_tests_first, shadow_exports_first, shadow_test_exports_first)
    if sum(ordering) > 1:
        raise ValueError("shadow compile ordering is mutually exclusive")
    if (any(ordering) or shadow_full_timeout is not None) and (shadow_select is None or shadow_result is None):
        raise ValueError("shadow scheduling requires a non-authorizing shadow result")
    if shadow_full_timeout is not None and not 0 < shadow_full_timeout <= MAX_SHADOW_FULL_TIMEOUT_SECONDS:
        raise ValueError("invalid shadow full verification timeout")
    if local_unbounded and (shadow_select is None or shadow_result is None or shadow_full_timeout is not None):
        raise ValueError("unbounded checks require a non-authorizing local result")
    started = time.monotonic()
    deadline = None
    if not local_unbounded:
        timeout_seconds = float(os.environ.get("PREPUSH_TIMEOUT_SECONDS", DEFAULT_TIMEOUT_SECONDS))
        if timeout_seconds <= 0 or timeout_seconds > MAX_CONFIGURED_TIMEOUT_SECONDS:
            raise SystemExit(
                "PREPUSH_TIMEOUT_SECONDS must be greater than zero and at most 360"
            )
        deadline = started + timeout_seconds
    base = resolve_base()
    paths = changed_files(base)
    packages = affected_packages(paths)
    test_commands = affected_test_commands(base, paths)
    declarative_engine_changed, declarative_data_changed = declarative_changes(paths)
    if declarative_engine_changed:
        test_commands = without_dedicated_declarative_tests(test_commands)
    checks: dict[str, dict[str, object]] = {}
    go_slots = threading.BoundedSemaphore(GO_TASK_CONCURRENCY)
    declarative_compile_finished = threading.Event()
    declarative_vet_finished = threading.Event()

    compile_task = ("compile-all", FULL_BUILD)
    if shadow_select is None and declaration_only(base):
        compile_task = ("compile-release", ["go", "build", "-p", "4", "-o", os.devnull, "./cmd/fugue-declarative-release"])
    build_before_tests = False
    tests_before_build = False
    primary_finished = None
    cache_seed = None
    use_full_timeout = False
    if shadow_select is not None:
        if shadow_result is None:
            raise ValueError("shadow replay must use a non-production result collector")
        selection = shadow_select(base)
        test_commands = selection["goTests"]
        compile_task = ("compile-all", selection["goBuilds"][0] if selection["goBuilds"] else None)
        build_before_tests = (shadow_build_first and selection.get("scope") == "dependency-closure"
                              and compile_task[1] is not None)
        tests_before_build = (shadow_test_first and selection.get("scope") == "dependency-closure"
                              and compile_task[1] is not None and bool(test_commands))
        if (shadow_primary_tests_first and selection.get("scope") == "dependency-closure"
                and compile_task[1] is not None and test_commands):
            primary_finished = threading.Event()
        if shadow_owner_first and selection.get("scope") == "dependency-closure":
            owner = selection["goRuntimeOwner"]
            cache_seed = ("owner-compile", ["go", "build", "-o", os.devnull, owner])
        if shadow_exports_first and selection.get("scope") == "dependency-closure" and compile_task[1]:
            build_args = compile_task[1][2:]
            if build_args[:2] == ["-o", os.devnull]:
                build_args = build_args[2:]
            cache_seed = ("runtime-export-compile", ["go", "list", "-export", *build_args])
        if shadow_test_exports_first and selection.get("scope") == "dependency-closure" and compile_task[1]:
            cache_seed = ("test-export-compile", test_archive_command(compile_task[1], test_commands))
        if selection.get("scope") == "full" and shadow_full_timeout is not None:
            use_full_timeout = True
            deadline = started + shadow_full_timeout
    go_dependent_tasks: dict[str, list[str] | None] = {
        "openapi-generated": [
            "go", "run", "./cmd/fugue-openapi-gen", "-spec", "openapi/openapi.yaml",
            "-routes-out", "internal/api/routes_gen.go", "-spec-out", "internal/apispec/spec_gen.go", "-cli-client-out", "internal/cli/client_openapi_gen.go", "-check",
        ],
    }
    non_go_tasks: dict[str, list[str] | None] = {}
    if tests_before_build or primary_finished is not None or cache_seed:
        # The generator reads the OpenAPI source and checked-in output. Its
        # check does not use the artifact built from the selected Go packages.
        non_go_tasks["openapi-generated"] = go_dependent_tasks.pop("openapi-generated")
    if LOCALPV_HOST_CONTRACT_INPUTS.intersection(paths):
        non_go_tasks["localpv-host-contract"] = [
            "go", "test", "-count=1", "./internal/localpvsafety/hostcontract",
        ]
    if LOCALPV_RENDERER_TEST_INPUTS.intersection(paths):
        non_go_tasks["localpv-host-renderer"] = [
            "go", "test", "-count=1", "./internal/localpvsafety/host",
        ]
    if any(name in {"scripts/prepush.py", "scripts/prepush_shadow.py", "scripts/test_prepush.py",
                    "scripts/test_prepush_shadow.py", "scripts/prepush_replay.py",
                    "scripts/test_prepush_replay.py", "scripts/prepush_shadow_fixture.py",
                    "scripts/prepush_shadow_contract.py",
                    "scripts/test_prepush_shadow_contract.py", "scripts/prepush_local.py",
                    "scripts/test_prepush_local.py", "scripts/select_postgres_regressions.py",
                    "scripts/test_select_postgres_regressions.py", "scripts/test_postgres_store.sh",
                    "scripts/production_synthetic_ci_build.sh", "Makefile"} for name in paths):
        non_go_tasks["prepush-selection-tests"] = [sys.executable, "-m", "unittest",
            "scripts.test_prepush", "scripts.test_prepush_shadow", "scripts.test_prepush_replay",
            "scripts.test_prepush_shadow_contract", "scripts.test_prepush_local", "scripts.test_select_postgres_regressions"]
    if any(name in {".github/workflows/ci.yml", "scripts/select_production_maintenance.py",
                    "scripts/test_select_production_maintenance.py", "scripts/select_dns_configuration.py",
                    "scripts/release_operations.py", "scripts/test_release_operations.py",
                    "scripts/test_select_dns_configuration.py"} or name.startswith(("deploy/environments/production/local-snapshot-review/",
                        "deploy/environments/production/node-worker-handoff/", "deploy/environments/production/dns-transport/")) for name in paths):
        non_go_tasks["production-maintenance-selection-tests"] = ["python3", "-m", "unittest",
            "scripts.test_select_production_maintenance", "scripts.test_select_dns_configuration", "scripts.test_release_operations"]
    if any(name.startswith("internal/pgimage/") or name in {"deploy/environments/production/cnpg-controller/release.json", "scripts/generate_postgres_image_catalog.py"} for name in paths):
        non_go_tasks["postgres-image-catalog-drift"] = [sys.executable, "scripts/generate_postgres_image_catalog.py", "--check"]
        non_go_tasks["postgres-image-catalog-tests"] = [sys.executable, "-m", "unittest", "scripts.test_generate_postgres_image_catalog"]
    if any(name.startswith("third_party/cloudnative-pg/") or name in {
            "Dockerfile.cnpg-candidate", "Dockerfile.postgres-baked-manager", "scripts/baked_postgres_contract.py",
            "scripts/verify_baked_postgres.py", "scripts/verify_cnpg_candidate.py", "scripts/postgres_baked_manager.sh",
            "scripts/smoke_cnpg_baked_manager.py", "scripts/test_baked_postgres.py", "scripts/release_external_controller.py",
            "scripts/test_release_external_controller.py", ".github/workflows/ci.yml"} for name in paths):
        non_go_tasks["baked-postgres-tests"] = ["python3", "-m", "unittest", "scripts.test_baked_postgres", "scripts.test_release_external_controller"]
    if any(name in {"scripts/install_compiler_input_zero_temp.py", "scripts/test_install_compiler_input_zero_temp.py", "internal/schemamigrate/compiler_input_zero_temp.sql", ".github/workflows/ci.yml"} or name.startswith("deploy/environments/production/compiler-input-safety/") for name in paths):
        non_go_tasks["input-zero-temp-tests"] = ["python3", "-m", "unittest", "scripts.test_install_compiler_input_zero_temp"]
    if any(name in {".github/workflows/ci.yml", "scripts/apply_app_mail_reconcile_handoff.py",
                    "scripts/test_verify_app_mail_standby.py", "scripts/verify_app_mail_standby.py",
                    "scripts/test_verify_app_mail_provider_runtime.py", "scripts/verify_app_mail_provider_runtime.py",
                    "scripts/test_apply_app_mail_reconcile_handoff.py", "scripts/rehearse_app_mail_handoff.py",
                    "scripts/verify_observation_rollback_floor.py", "internal/schemamigrate/app_mail_reconcile_activate.sql",
                    "deploy/releases/controller/app-mail-reconcile-handoff.json",
                    "deploy/releases/controller/app-mail-standby-observation.json"} for name in paths):
        non_go_tasks["app-mail-handoff-tests"] = [sys.executable, "-m", "unittest",
            "scripts.test_apply_app_mail_reconcile_handoff", "scripts.test_verify_app_mail_standby",
            "scripts.test_verify_app_mail_provider_runtime", "scripts.test_verify_observation_rollback_floor"]
    if any(name.startswith("internal/inputhistory/") or name in {
            "scripts/compiler_input_history_compatibility.py", "scripts/test_compiler_input_history_compatibility.py",
            "scripts/compiler_input_storage.py", "scripts/test_compiler_input_storage.py",

            "deploy/releases/components.json", ".github/workflows/ci.yml"} for name in paths):
        non_go_tasks["input-history-compatibility-tests"] = [sys.executable, "-m", "unittest",
            "scripts.test_compiler_input_history_compatibility", "scripts.test_compiler_input_storage"]
        non_go_tasks["input-deadline-tests"] = [sys.executable, "-m", "unittest", "scripts.test_compiler_input_deadline"]
    if any(name in {"scripts/longhorn_snapshot_map.py", "scripts/plan_longhorn_snapshot_recovery.py", "scripts/recover_longhorn_snapshot.py", "scripts/reconcile_longhorn_snapshot_cleanup.py", "scripts/run_longhorn_snapshot_cleanup.py", "scripts/install_longhorn_snapshot_cleanup.py", "scripts/test_run_longhorn_snapshot_cleanup.py", "scripts/test_reconcile_longhorn_snapshot_cleanup.py", "scripts/test_longhorn_snapshot_map.py", "scripts/test_plan_longhorn_snapshot_recovery.py", "scripts/test_recover_longhorn_snapshot.py", ".github/workflows/ci.yml"} or name.startswith(("deploy/environments/production/local-snapshot-review/", "deploy/environments/production/local-snapshot-cleanup/", "tests/snapshot-admission-cel/", "tests/snapshot-native-fold/")) for name in paths):
        non_go_tasks["local-snapshot-review-tests"] = ["python3", "-m", "unittest", "scripts.test_longhorn_snapshot_map", "scripts.test_plan_longhorn_snapshot_recovery", "scripts.test_recover_longhorn_snapshot", "scripts.test_reconcile_longhorn_snapshot_cleanup", "scripts.test_run_longhorn_snapshot_cleanup", "scripts.test_observe_longhorn_cleanup"]
        go_dependent_tasks["snapshot-admission-cel-tests"] = ["go", "-C", "tests/snapshot-admission-cel", "test", "-count=1", "./..."]
        go_dependent_tasks["snapshot-native-fold-tests"] = ["go", "-C", "tests/snapshot-native-fold", "test", "-count=1", "./..."]
    if any(name in {"scripts/cnpg_backup_retention.py", "scripts/test_cnpg_backup_retention.py", "scripts/cnpg_backup_history.py", "scripts/test_cnpg_backup_history.py", "scripts/reconcile_postgres_protection.py", ".github/workflows/ci.yml"} or name.startswith("deploy/environments/production/control-plane-backup-retention/") for name in paths):
        non_go_tasks["cnpg-count-retention-tests"] = ["python3", "-m", "unittest", "scripts.test_cnpg_backup_retention", "scripts.test_cnpg_backup_history"]
        non_go_tasks["postgres-protection-writer-tests"] = ["python3", "-m", "unittest", "discover", "-s", "scripts", "-p", "test_reconcile_postgres_protection.py"]
    if any(name in {"scripts/configure_postgres_bootstrap.py", "scripts/test_configure_postgres_bootstrap.py", ".github/workflows/ci.yml", "deploy/environments/production/managed-postgres/bootstrap-cpu.json"} for name in paths):
        non_go_tasks["postgres-bootstrap-cpu-tests"] = ["python3", "-m", "unittest", "scripts.test_configure_postgres_bootstrap"]
    if any(name in {"scripts/observe_dns_failure_timeline.py", "scripts/test_observe_dns_failure_timeline.py"} for name in paths):
        non_go_tasks["dns-failure-timeline-tests"] = ["python3", "-m", "unittest", "scripts.test_observe_dns_failure_timeline"]
    if any(name in {"scripts/observe_capacity_recovery.py",
        "scripts/capacity_observer_bundle.py",
        "scripts/test_capacity_observer_bundle.py",
        "scripts/setup_capacity_namespace.py",
        "scripts/test_setup_capacity_namespace.py",
        "deploy/environments/production/capacity-observer/fugue-capacity-observer.service",
        "deploy/environments/production/capacity-observer/fugue-capacity-netns.service", "scripts/test_capacity_observer.py", ".github/workflows/ci.yml"} for name in paths):
        non_go_tasks["capacity-observer-tests"] = [
            "python3", "-m", "unittest", "scripts.test_capacity_observer", "scripts.test_setup_capacity_namespace",
            "scripts.test_capacity_observer_bundle",
        ]
    if any(name in {"scripts/reconcile_edge_member.py", "scripts/test_reconcile_edge_member.py", ".github/workflows/ci.yml"} or name.startswith("deploy/environments/production/edge-member-recovery/") for name in paths):
        non_go_tasks["edge-member-recovery-tests"] = ["python3", "-m", "unittest", "scripts.test_reconcile_edge_member"]
    if any(name in {"scripts/expand_postgres_volume.py", "scripts/test_expand_postgres_volume.py", ".github/workflows/ci.yml"} or name.startswith("deploy/environments/production/postgres-volume-expansion/") for name in paths):
        non_go_tasks["postgres-volume-expansion-tests"] = ["python3", "-m", "unittest", "scripts.test_expand_postgres_volume"]
    preview_changed = any(
        name == "scripts/configure_edge_offline.py"
        or name.startswith(("cmd/fugue-offline-preview/", "internal/platformproducer/"))
        for name in paths
    )
    if preview_changed or any(name in {"scripts/test_configure_edge_offline.py", "scripts/test_configure_edge_offline_recovery.py", ".github/workflows/ci.yml"} or name.startswith("deploy/environments/production/edge-offline/") for name in paths):
        non_go_tasks["edge-offline-configuration-tests"] = ["python3", "-m", "unittest", "scripts.test_configure_edge_offline", "scripts.test_configure_edge_offline_recovery"]
    for script in ("reconcile_managed_ssh_keys", "reconcile_managed_ssh_runtime", "verify_managed_ssh_image", "verify_ssh_front_image", "stage_managed_ssh_fronts", "reconcile_fixed_node_retention", "observe_managed_ssh_front", "select_managed_ssh_transport", "run_ssh_identity_maintenance"):
        if any(name in {f"scripts/{script}.py", f"scripts/test_{script}.py"} for name in paths):
            non_go_tasks[script.replace("_", "-")+"-tests"] = ["python3", "-m", "unittest", f"scripts.test_{script}"]
    if any(name in {"scripts/observe_worker_standby.py", "scripts/test_observe_worker_standby.py", "scripts/observe_front_candidate.py"} or name.startswith("deploy/environments/production/worker-standby-observation/") for name in paths):
        non_go_tasks["worker-standby-observation-tests"] = ["python3", "-m", "unittest", "scripts.test_observe_worker_standby"]
    if any(name in {"scripts/reconcile_cell_trust.py", "scripts/test_reconcile_cell_trust.py"} or name.startswith("deploy/environments/production/cell-trust/") for name in paths):
        non_go_tasks["cell-trust-tests"] = ["python3", "-m", "unittest", "scripts.test_reconcile_cell_trust"]
    if preview_changed or any(name in {"scripts/configure_dynamic_quality.py", "scripts/test_configure_dynamic_quality.py", "scripts/dns_availability_recovery.py", "scripts/test_dns_availability_recovery.py", "scripts/configure_business_exploration.py", "scripts/test_configure_business_exploration.py", ".github/workflows/ci.yml"} or name.startswith("deploy/environments/production/routing-dynamic-quality/") for name in paths):
        non_go_tasks["dynamic-quality-configuration-tests"] = ["python3", "-m", "unittest", "scripts.test_configure_dynamic_quality", "scripts.test_configure_business_exploration", "scripts.test_dns_availability_recovery"]
    if any(name in {"scripts/replace_front_executor.py", "scripts/test_replace_front_executor.py",
                    "scripts/front_activation_witness.py", "scripts/test_front_activation_witness.py",
                    ".github/workflows/ci.yml"} or name.startswith("deploy/environments/production/front-executor-replacement/") for name in paths):
        non_go_tasks["front-executor-replacement-tests"] = ["python3", "-m", "unittest", "scripts.test_replace_front_executor", "scripts.test_front_activation_witness"]
    if any(name in {"scripts/observe_front_candidate.py", "scripts/test_observe_front_candidate.py"} for name in paths):
        non_go_tasks["front-candidate-observation-tests"] = ["python3", "-m", "unittest", "scripts.test_observe_front_candidate"]
    if any(name in {".github/workflows/ci.yml", "scripts/provision_guardian_route_recovery_preview.py",
                    "scripts/test_provision_guardian_route_recovery_preview.py",
                    "scripts/guardian_route_preview_database_release.sh", "deploy/releases/guardian/route-preview-database.json",
                    "deploy/releases/guardian/route-projection-installer-database.json",
                    "deploy/releases/guardian/route-projection-authorizer-database.json",
                    "deploy/releases/guardian/api-route-recovery-baseline.json",
                    "scripts/observe_api_route_recovery_baseline.py",
                    "scripts/test_observe_api_route_recovery_baseline.py"} for name in paths):
        non_go_tasks["guardian-route-preview-database-tests"] = [
            "python3", "-B", "-m", "unittest", "scripts.test_provision_guardian_route_recovery_preview",
            "scripts.test_observe_api_route_recovery_baseline",
        ]
    if any(name in {"scripts/verify_route_recovery_schedule_comparison.py",
                    "scripts/test_verify_route_recovery_schedule_comparison.py"} for name in paths):
        non_go_tasks["route-recovery-schedule-comparison-tests"] = [
            "python3", "-B", "-m", "unittest", "scripts.test_verify_route_recovery_schedule_comparison",
        ]
    if any(name in {".github/workflows/ci.yml", "scripts/node_worker_handoff.py", "scripts/run_node_worker_handoff.py",
                    "scripts/test_node_worker_handoff.py", "scripts/test_run_node_worker_handoff.py",
                    "scripts/http3_worker_access.py", "scripts/check_http3_ingress.py", "scripts/replace_idle_worker_slot.py",
                    "scripts/passive_asn_backend_policy.py"}
           or name.startswith("deploy/environments/production/node-worker-handoff/") for name in paths):
        non_go_tasks["node-worker-handoff-tests"] = ["python3", "-m", "unittest", "scripts.test_node_worker_handoff", "scripts.test_run_node_worker_handoff"]
    if any(name in {".github/workflows/ci.yml", "scripts/retire_front_hostport.py", "scripts/test_retire_front_hostport.py"}
           or name.startswith("deploy/environments/production/front-hostport-retirement/") for name in paths):
        non_go_tasks["front-hostport-retirement-tests"] = ["python3", "-m", "unittest", "scripts.test_retire_front_hostport"]
    if any(name in {".github/actions/deploy-declarative-component/action.yml", "scripts/check_http3_ingress.py",
                    "scripts/test_check_http3_ingress.py", "scripts/http3_worker_access.py",
                    "scripts/test_http3_worker_access.py", "scripts/passive_asn_backend_policy.py"}
           or name.startswith("deploy/releases/edge-client-http3-") for name in paths):
        non_go_tasks["http3-ingress-tests"] = ["python3", "-m", "unittest", "scripts.test_check_http3_ingress",
                                             "scripts.test_http3_worker_access"]
    if any("edge_fleet" in name or name in {"scripts/http3_worker_access.py", "scripts/check_http3_ingress.py",
            "scripts/run_node_worker_handoff.py", "scripts/replace_idle_worker_slot.py",
            "deploy/environments/production/edge-fleet/policy.json"} for name in paths):
        non_go_tasks["edge-fleet-tests"] = ["python3", "-B", "-m", "unittest", "scripts.test_edge_fleet"]
    if any(name in {".github/actions/deploy-declarative-component/action.yml", "scripts/check_unselected_front_roll.py",
                    "scripts/test_check_unselected_front_roll.py", "scripts/verify_front_rollout_images.py",
                    "scripts/test_verify_front_rollout_images.py"} or name.endswith("/unselected-front.json") for name in paths):
        non_go_tasks["unselected-front-roll-tests"] = [
            "python3", "-m", "unittest", "scripts.test_check_unselected_front_roll", "scripts.test_verify_front_rollout_images",
        ]
    if any(name in {".github/actions/observe-passive-asn-trial/action.yml",
                    "scripts/prepare_passive_asn_trial.py", "scripts/test_prepare_passive_asn_trial.py",
                    "scripts/recover_passive_asn_trial.py", "scripts/test_recover_passive_asn_trial.py",
                    "scripts/select_passive_asn_trial_preflight.py", "scripts/test_select_passive_asn_trial_preflight.py",
                    "scripts/verify_passive_asn_comparison.py", "scripts/test_verify_passive_asn_comparison.py"}
           or name.startswith("deploy/environments/production/passive-asn-trial/")
           or name.startswith(("scripts/passive_asn_", "scripts/test_passive_asn_")) for name in paths):
        non_go_tasks["passive-asn-trial-tests"] = [
            "python3", "-B", "-m", "unittest", "scripts.test_passive_asn_inventory_release",
            "scripts.test_passive_asn_comparison_trial", "scripts.test_passive_asn_trial_journal",
            "scripts.test_prepare_passive_asn_trial", "scripts.test_verify_passive_asn_comparison",
            "scripts.test_select_passive_asn_trial_preflight", "scripts.test_recover_passive_asn_trial",
            "scripts.test_passive_asn_serving_evidence",
        ]
    if any(name in {".github/workflows/ci.yml", "scripts/release_idle_front_standby.py", "scripts/test_release_idle_front_standby.py"}
           or name.startswith("deploy/environments/production/idle-front-standby-release/") for name in paths):
        non_go_tasks["idle-front-standby-release-tests"] = ["python3", "-m", "unittest", "scripts.test_release_idle_front_standby"]
    if packages:
        vet_task = ["go", "vet", *packages]
        if declarative_engine_changed or tests_before_build or primary_finished is not None:
            non_go_tasks["affected-vet"] = vet_task
        else:
            go_dependent_tasks["affected-vet"] = vet_task
    if any(name in {"scripts/reconcile_dns_transport.py", "scripts/test_reconcile_dns_transport.py", "scripts/recover_dns_transport.py", "scripts/test_recover_dns_transport.py", "scripts/inspect_dns_predecessor.py", "scripts/test_inspect_dns_predecessor.py", "scripts/retire_dns_hostport.py", "scripts/test_retire_dns_hostport.py"} or name.startswith(("deploy/environments/production/dns-transport/", "deploy/environments/production/dns-port-retirement/")) for name in paths):
        non_go_tasks["dns-transport-tests"] = ["python3", "-m", "unittest", "scripts.test_reconcile_dns_transport", "scripts.test_recover_dns_transport", "scripts.test_inspect_dns_predecessor", "scripts.test_retire_dns_hostport"]
    if any(name in {"scripts/renew_producer_publication.py", "scripts/test_renew_producer_publication.py"} or name.startswith("deploy/environments/production/producer-renewal/") for name in paths):
        non_go_tasks["producer-renewal-tests"] = ["python3", "-m", "unittest", "scripts.test_renew_producer_publication"]
    if any(name in {"scripts/bootstrap_cell_producer.py", "scripts/test_bootstrap_cell_producer.py", "scripts/bootstrap_dns_producer.py", "scripts/test_bootstrap_dns_producer.py"} or name.startswith("deploy/environments/production/cell-producers/") for name in paths):
        non_go_tasks["cell-producer-bootstrap-tests"] = ["python3", "-m", "unittest", "scripts.test_bootstrap_cell_producer", "scripts.test_bootstrap_dns_producer"]
    if any(name in {"scripts/configure_runtime_input.py", "scripts/test_configure_runtime_input.py", "scripts/refresh_producer_dependencies.py", "scripts/test_refresh_producer_dependencies.py", "scripts/reconfigure_cell_producer.py", "scripts/test_reconfigure_cell_producer.py", "scripts/expand_cell_membership.py", "scripts/test_expand_cell_membership.py", ".github/workflows/ci.yml"} or name.startswith(("deploy/environments/production/runtime-input-reconfiguration/", "deploy/environments/production/cell-producer-reconfiguration/", "deploy/environments/production/cell-membership-expansion/")) for name in paths):
        non_go_tasks["cell-producer-reconfiguration-tests"] = ["python3", "-m", "unittest", "scripts.test_configure_runtime_input", "scripts.test_reconfigure_cell_producer", "scripts.test_expand_cell_membership", "scripts.test_refresh_producer_dependencies"]
    if any(name in {"scripts/reconfigure_physical_dns.py", "scripts/test_reconfigure_physical_dns.py", "scripts/publish_agent_edge_shadow.py", "scripts/bootstrap_cell_producer.py", "scripts/reconfigure_cell_producer.py", ".github/workflows/ci.yml"} or name.startswith("deploy/environments/production/routing-physical-dns/") for name in paths):
        non_go_tasks["physical-dns-reconfiguration-tests"] = ["python3", "-m", "unittest", "scripts.test_reconfigure_physical_dns"]
    if any(name in {"scripts/retire_dns_selector.py", "scripts/test_retire_dns_selector.py", "scripts/reconfigure_physical_dns.py", "scripts/audit_dns_selector_retirement.py", ".github/workflows/ci.yml"} or name.startswith("deploy/environments/production/routing-dns-retirement/") for name in paths):
        non_go_tasks["dns-selector-retirement-tests"] = ["python3", "-m", "unittest", "scripts.test_retire_dns_selector", "scripts.test_reconfigure_physical_dns", "scripts.test_audit_dns_selector_retirement"]
    if any(name in {"scripts/bootstrap_cell_inventory.py", "scripts/test_bootstrap_cell_inventory.py"} or name.startswith("deploy/environments/production/cell-inventory/") for name in paths):
        non_go_tasks["cell-inventory-bootstrap-tests"] = ["python3", "-m", "unittest", "scripts.test_bootstrap_cell_inventory"]
    if any(name in {"scripts/stage_dns_authority_transition.py", "scripts/test_stage_dns_authority_transition.py", "scripts/dns_publication_precondition.py"} or name.startswith("deploy/environments/production/dns-authority-stage/") for name in paths):
        non_go_tasks["dns-authority-stage-tests"] = ["python3", "-m", "unittest", "scripts.test_stage_dns_authority_transition"]
    if any(name in {".github/workflows/ci.yml", "scripts/test_runner_workspace_ownership.py"} for name in paths):
        non_go_tasks["runner-workspace-ownership-tests"] = ["python3", "-m", "unittest", "scripts.test_runner_workspace_ownership"]
    if any(name in {"scripts/promote_dns_authority.py", "scripts/test_promote_dns_authority.py", "scripts/dns_publication_precondition.py"} or name.startswith("deploy/environments/production/dns-authority-promotion/") for name in paths):
        non_go_tasks["dns-authority-promotion-tests"] = ["python3", "-m", "unittest", "scripts.test_promote_dns_authority"]
    if any(name in {"scripts/reconcile_dns_probe_egress.py", "scripts/test_reconcile_dns_probe_egress.py"} or name.startswith("deploy/environments/production/dns-probe-egress/") for name in paths):
        non_go_tasks["dns-probe-egress-tests"] = ["python3", "-m", "unittest", "scripts.test_reconcile_dns_probe_egress"]
    if any(name in {"scripts/enroll_cell_member.py", "scripts/test_enroll_cell_member.py", "scripts/bootstrap_cell_inventory.py"} or name.startswith("deploy/environments/production/cell-member-enrollment/") for name in paths):
        non_go_tasks["cell-member-enrollment-tests"] = ["python3", "-m", "unittest", "scripts.test_enroll_cell_member", "scripts.test_bootstrap_cell_inventory"]
    if any(name in {"scripts/promote_cell_routes.py", "scripts/test_promote_cell_routes.py", "scripts/bootstrap_cell_inventory.py"} or name.startswith("deploy/environments/production/cell-route-promotion/") for name in paths):
        non_go_tasks["cell-route-promotion-tests"] = ["python3", "-m", "unittest", "scripts.test_promote_cell_routes"]
    if any(name in {"scripts/prepush.py", "scripts/test_prepush.py"} for name in paths):
        non_go_tasks["prepush-receipt-tests"] = ["python3", "-m", "unittest", "scripts.test_prepush"]
    if any(name in {"scripts/test_verify_registry_image.py", "scripts/verify_registry_image.py"} for name in paths):
        non_go_tasks["registry-verifier-tests"] = [
            "python3", "-m", "unittest", "scripts.test_verify_registry_image",
        ]

    if any(name in {"scripts/publish_diagnostic_catalog.py", "scripts/test_publish_diagnostic_catalog.py"}
           or name.startswith("deploy/environments/production/diagnostics/") for name in paths):
        non_go_tasks["diagnostic-publication-tests"] = ["python3", "-m", "unittest", "scripts.test_publish_diagnostic_catalog"]

    if any(name in {"scripts/publish_storage_policy.py", "scripts/test_publish_storage_policy.py"}
           or name.startswith("deploy/environments/production/storage-policy/") for name in paths):
        non_go_tasks["storage-policy-tests"] = ["python3", "-m", "unittest", "scripts.test_publish_storage_policy"]

    if set(paths) & {
        "deploy/environments/production/app-tcp-transport/listeners.json",
        "scripts/app_tcp_transport_ci.sh", "scripts/reconcile_app_tcp_transport.py",
        "scripts/test_reconcile_app_tcp_transport.py",
    }:
        non_go_tasks["app-tcp-transport-tests"] = [sys.executable, "-m", "unittest", "scripts.test_reconcile_app_tcp_transport"]

    if any(name in {"scripts/apply_automation_shadow_handoff.py", "scripts/test_apply_automation_shadow_handoff.py",
                    "scripts/verify_automation_shadow_continuity.py", "scripts/test_verify_automation_shadow_continuity.py",
                    "deploy/releases/automation-shadow-worker/continuity-observation.json",
                    "deploy/releases/automation-shadow-worker/writer-handoff.json"} for name in paths):
        non_go_tasks["automation-shadow-handoff-tests"] = [sys.executable, "-m", "unittest",
            "scripts.test_apply_automation_shadow_handoff", "scripts.test_verify_automation_shadow_continuity"]

    declarative_tests = declarative_test_command(declarative_engine_changed, declarative_data_changed)
    if declarative_tests:
        non_go_tasks["declarative-release-tests"] = declarative_tests

    local_checks = {
        "diff-check": lambda remaining: diff_check(base, paths, remaining),
        "gofmt": lambda remaining: gofmt_check([name for name in paths if name.endswith(".go") and (ROOT / name).is_file()], remaining),
        "shell-syntax": lambda remaining: shell_syntax_check(paths, remaining),
    }
    if LOCALPV_BOOT_SOURCES.keys() & set(paths):
        local_checks["localpv-updater-generation"] = lambda remaining: localpv_updater_generation_check(base, paths, remaining)
    if any(name.startswith("deploy/helm/fugue/") for name in paths):
        go_dependent_tasks["helm-lint-render"] = None

    failures: list[tuple[str, str]] = []
    warm_test_result: tuple[int, str, float] | None = None
    shadow_test_timings: list[dict[str, object]] | None = [] if shadow_select is not None else None

    def record(name: str, before: float, status: int, output: str) -> None:
        if name == "affected-tests" and warm_test_result is not None:
            warm_status, warm_output, warm_before = warm_test_result
            status = warm_status or status
            output = warm_output + output
            before = warm_before
        checks[name] = {"durationMs": round((time.monotonic() - before) * 1000), "status": "pass" if status == 0 else "fail"}
        if status != 0:
            failures.append((name, bounded_failure_output(output)))

    def execute(name: str, command: list[str] | None) -> tuple[int, str, float]:
        before = time.monotonic()
        if name == "affected-vet" and declarative_engine_changed:
            remaining = time_remaining(deadline, before)
            if remaining == 0 or not declarative_compile_finished.wait(remaining):
                return 124, "pre-push deadline exceeded before declarative compile completed", before
        if name == "declarative-release-tests" and (declarative_engine_changed or declarative_data_changed):
            remaining = time_remaining(deadline, before)
            if remaining == 0 or not declarative_compile_finished.wait(remaining):
                return 124, "pre-push deadline exceeded before declarative compile completed", before
        if name == "declarative-release-tests" and "affected-vet" in non_go_tasks:
            remaining = time_remaining(deadline, before)
            if remaining == 0 or not declarative_vet_finished.wait(remaining):
                return 124, "pre-push deadline exceeded before declarative vet completed", before
        if name == "affected-tests":
            status, output = run_test_commands(
                test_commands, deadline, go_slots,
                prioritized=shadow_select is None, shadow_timings=shadow_test_timings,
                primary_finished=primary_finished,
            )
        elif name == "helm-lint-render":
            status, output = helm_check(time_remaining(deadline, before))
        elif command is None:
            status, output = 124, f"pre-push task {name} has no command"
        else:
            # Both Python suites compile and start the same Go preview binary.
            if command[0] == "go" or name in {"edge-offline-configuration-tests", "dynamic-quality-configuration-tests"}:
                with go_slots:
                    remaining = time_remaining(deadline, time.monotonic())
                    if remaining == 0:
                        status, output = 124, "pre-push deadline exceeded"
                    else:
                        status, output = run(command, task_timeout_seconds(name, remaining))
            else:
                status, output = run(command, task_timeout_seconds(name, time_remaining(deadline, before)))
        if name == "affected-vet" and declarative_engine_changed:
            declarative_vet_finished.set()
        if name == compile_task[0] and (declarative_engine_changed or declarative_data_changed):
            declarative_compile_finished.set()
        return status, output, before

    warm_affected = shadow_select is None and warm_affected_tests_before_compile(test_commands)
    if warm_affected:
        # Serialize only cold test compilation, not the entire API suite. The
        # full, unchanged test commands still run below alongside compilation.
        # Otherwise idle/runtime test time consumes the shared deadline before
        # the compiler and vet even start. Warming is never a test substitute.
        warm_commands = [["go", "test", command[2], "-run", "^$"] for command in test_commands if command[2] in SERIAL_WARM_TEST_PACKAGES]
        before = time.monotonic()
        status, output = run_test_commands(warm_commands, deadline, go_slots)
        warm_test_result = (status, output, before)

    phase_one_workers = 1 + len(non_go_tasks) + (1 if test_commands else 0)
    with concurrent.futures.ThreadPoolExecutor(max_workers=phase_one_workers) as phase_one:
        compile_name, compile_command = compile_task
        compile_future = None
        non_go_futures = {}
        if cache_seed:
            openapi_command = non_go_tasks.pop("openapi-generated")
            non_go_futures[phase_one.submit(execute, "openapi-generated", openapi_command)] = "openapi-generated"
            # Publish Go archives to the shared cache before test and build
            # processes would compile those same archives independently.
            seed_name, seed_command = cache_seed
            seed_status, seed_output, seed_before = execute(seed_name, seed_command)
            record(seed_name, seed_before, seed_status, seed_output)
        if compile_command and not tests_before_build and primary_finished is None:
            compile_future = phase_one.submit(execute, compile_name, compile_command)
        affected_futures = {}
        if test_commands and not build_before_tests:
            affected_futures[phase_one.submit(execute, "affected-tests", None)] = "affected-tests"
        non_go_futures.update({
            phase_one.submit(execute, name, command): name
            for name, command in non_go_tasks.items()
        })

        for name, check in local_checks.items():
            before = time.monotonic()
            remaining = time_remaining(deadline, before)
            if remaining == 0:
                record(name, before, 124, "pre-push deadline exceeded")
                break
            status, output = check(remaining)
            record(name, before, status, output)

        if tests_before_build:
            test_future, = affected_futures
            test_future.result()
            compile_future = phase_one.submit(execute, compile_name, compile_command)
        if primary_finished is not None:
            # The main test batch populates the cache used by the build.
            # Contract and subprocess tests can finish while artifacts link.
            primary_finished.wait(time_remaining(deadline, time.monotonic()))
            compile_future = phase_one.submit(execute, compile_name, compile_command)
        if compile_future is None:
            checks[compile_name] = {"durationMs": 0, "status": "skipped"}
        else:
            compile_status, compile_output, compile_before = compile_future.result()
            record(compile_name, compile_before, compile_status, compile_output)

        if build_before_tests and test_commands:
            affected_futures[phase_one.submit(execute, "affected-tests", None)] = "affected-tests"

        if not failures and go_dependent_tasks:
            with concurrent.futures.ThreadPoolExecutor(
                max_workers=len(go_dependent_tasks)
            ) as go_phase:
                go_futures = {
                    go_phase.submit(execute, name, command): name
                    for name, command in go_dependent_tasks.items()
                }
                all_futures = {**affected_futures, **non_go_futures, **go_futures}
                for future in concurrent.futures.as_completed(all_futures):
                    name = all_futures[future]
                    status, output, before = future.result()
                    record(name, before, status, output)
        else:
            for name in go_dependent_tasks:
                checks[name] = {"durationMs": 0, "status": "skipped"}
            phase_one_futures = {**affected_futures, **non_go_futures}
            for future in concurrent.futures.as_completed(phase_one_futures):
                name = phase_one_futures[future]
                status, output, before = future.result()
                record(name, before, status, output)

    for name in ("affected-tests", "affected-vet", "helm-lint-render"):
        if name not in checks:
            checks[name] = {"durationMs": 0, "status": "skipped"}

    elapsed_ms = round((time.monotonic() - started) * 1000)
    source_commit = git_output(["rev-parse", "HEAD"]).decode("ascii").strip()
    base_commit = git_output(["rev-parse", base]).decode("ascii").strip()
    changed_digest = hashlib.sha256(b"\0".join(name.encode("utf-8") for name in paths)).hexdigest()
    receipt: dict[str, object] = {
        "apiVersion": "prepush.fugue.dev/v1",
        "baseCommit": base_commit,
        "changedFilesDigest": f"sha256:{changed_digest}",
        "checks": {name: checks[name] for name in sorted(checks)},
        "elapsedMs": elapsed_ms,
        "kind": "PrepushReceipt",
        "sourceCommit": source_commit,
        "status": "fail" if failures else "pass",
    }
    elapsed_limit_seconds = None
    if not local_unbounded:
        elapsed_limit_seconds = shadow_full_timeout if use_full_timeout else elapsed_timeout_seconds(set(checks))
    elapsed_limit_ms = None if elapsed_limit_seconds is None else round(elapsed_limit_seconds * 1000)
    over_budget = elapsed_limit_ms is not None and elapsed_ms >= elapsed_limit_ms
    if shadow_select is not None:
        shadow_result({
            "elapsedMs": elapsed_ms,
            "elapsedLimitMs": elapsed_limit_ms,
            "checks": receipt["checks"],
            "goTestTimings": shadow_test_timings,
            "status": "fail" if failures or over_budget else "pass",
            "selection": selection,
        })
    else:
        encoded = write_receipt(receipt)
        sys.stdout.buffer.write(encoded)
    if failures:
        for name, output in failures:
            print(f"prepush {name} failed", file=sys.stderr)
            if output.strip():
                print(output.rstrip(), file=sys.stderr)
        return 1
    if over_budget:
        print(f"prepush exceeded {elapsed_limit_seconds:g}s: {elapsed_ms}ms", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
