import os
from pathlib import Path
import re
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from scripts import prepush, prepush_shadow as shadow


ROOT = Path("/checkout")


def pkg(path, **fields):
    return {"Dir": str(ROOT / path), "ImportPath": "demo/" + path, "GoFiles": ["impl.go"], "TestGoFiles": ["impl_test.go"], **fields}


def repository_consumers():
    return [pkg(path.removeprefix("./")) for path in sorted(shadow.REPOSITORY_TEST_CONSUMERS)]


class SelectionTest(unittest.TestCase):
    def test_real_edge_qualification_has_no_shipping_consumers(self):
        from scripts.select_postgres_regressions import local_edits
        paths = sorted(p.relative_to(prepush.ROOT).as_posix()
                       for pattern in ("internal/edge/event_*_test.go", "tests/edge-event/**/*")
                       for p in prepush.ROOT.glob(pattern) if p.is_file())
        self.assertIn("tests/edge-event/assets/event_meter.lua", paths)
        self.assertIn("internal/edge/event_runtime_test.go", paths)
        self.assertEqual(local_edits(dict.fromkeys(paths, "M")), [])
        self.assertIsNone(local_edits({paths[0]: "D"}))
        self.assertIsNone(local_edits({paths[0]: "M", "internal/store/machines.go": "M"}))
        with patch.object(shadow, "go_impact") as graph, patch.object(subprocess, "check_output", return_value=""):
            graph.return_value.compiled = {"fugue/tests/edge-event/assets", "fugue/cmd/fugue-edge"}
            with self.assertRaisesRegex(ValueError, "escaped its test boundary"):
                shadow.edge_event_scope(paths)
        self.assertEqual(shadow.edge_event_scope(["internal/edge/flow_phases.go"]), "shared")
        for other in ("internal/store/store.go", "deploy/releases/api/intent.json",
                      "tests/edge-event/unknown", "Dockerfile.edge"):
            with self.subTest(path=other):
                self.assertEqual(shadow.edge_event_scope([*paths, other]), "shared")
        self.assertEqual(shadow.edge_event_scope(["internal/cli/explain.go"]), "")

    def setUp(self):
        self.graph = [pkg("domain"), pkg("facade", Imports=["demo/domain"]), pkg("cmd", Imports=["demo/facade"]), pkg("contract", XTestImports=["demo/facade"]), pkg("extra", TestImports=["demo/domain"]), pkg("unrelated")]

    def test_runtime_reverse_closure_includes_internal_and_external_test_imports(self):
        result = shadow.select(["domain/impl.go"], self.graph, ROOT)
        self.assertEqual(result["goTests"], [["go", "test", "./cmd", "./contract", "./domain", "./extra", "./facade"]])
        self.assertEqual(result["goBuilds"], [["go", "build", "./cmd", "./domain", "./facade"]])
        self.assertEqual(result["goRuntimeOwner"], "./domain")

    def test_backup_inventory_change_scopes_api_to_backup_contract_tests(self):
        source = pkg("internal/backupusage/inventoryscan", GoFiles=["service.go"])
        api = pkg("internal/api", Imports=["demo/internal/backupusage/inventoryscan"])
        command = pkg("cmd/fugue-api", Imports=["demo/internal/api"])
        graph = [source, api, command]
        result = shadow.select(["internal/backupusage/inventoryscan/service.go"], graph, ROOT)
        pattern = shadow.DEPENDENT_TEST_FILTERS[("./internal/backupusage/inventoryscan", "./internal/api")]
        self.assertEqual(result["scope"], "dependency-closure")
        self.assertIn(["go", "test", "-run", pattern, "./internal/api"], result["goTests"])
        self.assertFalse(any("./internal/api" in command and "-run" not in command for command in result["goTests"]))
        for name in ("TestBackupInventoryResumesAcrossReplicasAndPreservesComplete", "TestBackupUsageEndpointAndMetricsExposeCompletePhysicalInventory", "TestMetricsReadCannotStartR2Work", "TestInventorySeparatesDeclaredRepositoryBlocksFromArtifactObjects",):
            self.assertRegex(name, pattern)
        direct_api_change = shadow.select(["internal/api/impl.go"], graph, ROOT)
        self.assertIn("./internal/api", direct_api_change["goTests"][0])
        self.assertNotIn("-run", direct_api_change["goTests"][0])

    def test_test_only_does_not_rebuild_or_retest_consumers(self):
        result = shadow.select(["facade/impl_test.go"], self.graph, ROOT)
        self.assertEqual(result["scope"], "test-only")
        self.assertEqual(result["goTests"], [["go", "test", "./facade"]])
        self.assertEqual(result["goBuilds"], [])

    def test_embed_ownership_and_single_package_build(self):
        result = shadow.select(["files/template.txt"], [pkg("files", EmbedFiles=["template.txt"])], ROOT)
        self.assertEqual(result["goTests"], [["go", "test", "./files"]])
        self.assertEqual(result["goBuilds"], [["go", "build", "-o", os.devnull, "./files"]])

    def test_only_literal_existing_test_embeds_are_owned(self):
        owner = "internal/localpvsafety/host"
        filename = "test_localpv_unit.py"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            (root / owner).mkdir(parents=True)
            fixture = root / owner / filename
            fixture.write_text("# test data\n")
            graph = [pkg(owner, Dir=str(root / owner), EmbedFiles=["localpv_unit.py"], TestEmbedPatterns=[filename]), pkg("internal/api", Dir=str(root / "internal/api"), Imports=["demo/" + owner])]
            plan = shadow.select([owner + "/" + filename], graph, root)
            self.assertEqual(plan["scope"], "test-only")
            self.assertEqual(plan["goTests"], [["go", "test", "./" + owner]])
            self.assertEqual(plan["goBuilds"], [])
            graph[0]["TestEmbedPatterns"] = ["test_*.py"]
            self.assertEqual(shadow.select([owner + "/" + filename], graph, root)["scope"], "full")
            graph[0]["TestEmbedPatterns"] = [filename]
            fixture.unlink()
            self.assertEqual(shadow.select([owner + "/" + filename], graph, root)["scope"], "full")

    def test_compile_inputs_are_runtime_inputs_and_dependency_errors_fail_wide(self):
        for field in ("CXXFiles", "HFiles", "SFiles", "SysoFiles"):
            graph = [pkg("domain", **{field: ["native"]}), pkg("cmd", Imports=["demo/domain"])]
            with self.subTest(field=field):
                self.assertEqual(shadow.select(["domain/native"], graph, ROOT)["goBuilds"], [["go", "build", "./cmd", "./domain"]])
        for field in ("Error", "DepsErrors"):
            with self.subTest(field=field):
                graph = [pkg("domain", **{field: {"Err": "missing input"}})]
                self.assertEqual(shadow.select(["domain/impl.go"], graph, ROOT)["scope"], "full")

    def test_unknown_deleted_cross_package_or_incomplete_graph_fail_wide(self):
        for paths in (["go.mod"], ["domain/deleted.go"], ["assets/fixture.json"], ["domain/impl.go", "unrelated/impl.go"], []):
            with self.subTest(paths=paths):
                self.assertEqual(shadow.select(paths, self.graph, ROOT)["scope"], "full")
        self.assertEqual(shadow.select(["domain/impl.go"], [pkg("domain", Incomplete=True)], ROOT)["scope"], "full")

    def test_omitted_legacy_suite_is_visible_and_forces_full_go(self):
        with (
            patch.object(shadow, "git_paths", return_value=["domain/impl.go"]),
            patch.object(prepush, "changed_files", return_value=["domain/impl.go"]),
            patch.object(prepush, "affected_test_commands", return_value=[["go", "test", "./other", "-run", "^TestX$"]]),
            patch.object(prepush, "run", return_value=(0, "")),
            patch.object(shadow, "packages_from_stream", return_value=[pkg("domain"), *repository_consumers()]),
            patch.object(prepush, "ROOT", ROOT),
            patch.object(prepush, "git_output", return_value=b"abc\n"),
        ):
            result = shadow.report("HEAD")
        self.assertEqual(result["scope"], "full")
        self.assertEqual(result["omittedLegacyPackagesBeforeFallback"], ["./other"])
        self.assertEqual(result["gate"], "report-only")

    def test_matching_package_does_not_hide_narrowed_legacy_tests(self):
        full = ["go", "test", "./root"]
        legacy_filtered = ["go", "test", "./root", "-run", "^TestExisting$"]
        candidate_filtered = ["go", "test", "-run", "^TestExisting$", "./root"]
        other_filter = ["go", "test", "-run", "^TestOther$", "./root"]
        uncached = ["go", "test", "-count=1", "./leaf", "./root"]
        self.assertEqual(shadow.omitted_legacy_packages([full], [candidate_filtered]), ["./root"])
        self.assertEqual(shadow.omitted_legacy_packages([legacy_filtered], [other_filter]), ["./root"])
        self.assertEqual(shadow.omitted_legacy_packages([legacy_filtered], [candidate_filtered]), [])
        self.assertEqual(shadow.omitted_legacy_packages([full, legacy_filtered], [uncached]), [])

    def test_git_diffs_include_both_rename_sides_and_untracked_paths(self):
        with tempfile.TemporaryDirectory() as location:
            directory = Path(location)

            def git(*args):
                subprocess.run(["git", *args], cwd=directory, capture_output=True, check=True)

            git("init")
            (directory / "old.go").write_text("package example\n")
            git("add", "old.go")
            git("-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "-m", "base")
            git("mv", "old.go", "new.go")
            (directory / "fixture.txt").touch()
            with patch.object(prepush, "ROOT", directory):
                self.assertEqual(shadow.git_paths("HEAD"), ["fixture.txt", "new.go", "old.go"])

    def test_live_go_graph_catches_a_transitive_test_only_contract_regression(self):
        with tempfile.TemporaryDirectory() as location:
            root = Path(location)
            files = {
                "go.mod": "module test.example/fugue-shadow\n\ngo 1.22\n",
                "domain/core.go": 'package domain\nfunc Value() string { return "stable" }\n',
                "facade/adapter.go": (
                    'package facade\nimport "test.example/fugue-shadow/domain"\n'
                    'func Value() string { return domain.Value() }\n'
                ),
                "contract/contract.go": "package contract\n",
                "contract/contract_test.go": (
                    'package contract_test\nimport ("testing"; "test.example/fugue-shadow/facade")\n'
                    'func TestProjectionContract(t *testing.T) { '
                    'if facade.Value() != "stable" { t.Fatal("projection drift") } }\n'
                ),
                "unrelated/unrelated.go": "package unrelated\n",
            }
            for name, contents in files.items():
                path = root / name
                path.parent.mkdir(exist_ok=True)
                path.write_text(contents)

            def run(command):
                return subprocess.run(command, cwd=root, text=True, capture_output=True, timeout=45, check=False)

            baseline = run(["go", "test", "./..."])
            self.assertEqual(baseline.returncode, 0, baseline.stderr)
            changed = root / "domain/core.go"
            changed.write_text(files["domain/core.go"].replace('"stable"', '"drifted"'))
            graph = run(["go", "list", "-json=" + ",".join(shadow.FIELDS), "./..."])
            self.assertEqual(graph.returncode, 0, graph.stderr)
            plan = shadow.select(["domain/core.go"], shadow.packages_from_stream(graph.stdout), root)
            self.assertEqual(plan["scope"], "dependency-closure")
            self.assertEqual(plan["goTests"], [["go", "test", "./contract", "./domain", "./facade"]])
            self.assertEqual(plan["goBuilds"], [["go", "build", "./domain", "./facade"]])
            witness = run(plan["goTests"][0])
            oracle = run(["go", "test", "-count=1", "./..."])
            for result in (witness, oracle):
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("projection drift", result.stdout, result.stderr)

    def test_literal_source_reader_is_selected_but_is_not_a_build_target(self):
        path = "internal/observability/pipeline.go"
        owner = pkg("internal/observability")
        owner["GoFiles"] = ["pipeline.go"]
        reader = pkg("internal/platformsafety")
        # There is deliberately no import in either direction.
        plan = shadow.select([path], [owner, reader], ROOT)
        self.assertEqual(plan["goTests"], [["go", "test", "./internal/observability"], ["go", "test", "-count=1", "./internal/platformsafety"]])
        self.assertEqual(plan["goBuilds"], [["go", "build", "-o", os.devnull, "./internal/observability"]])
        self.assertEqual(shadow.select([path], [owner], ROOT)["scope"], "full")
        unrelated = shadow.select(["internal/observability/impl_test.go"], [owner, reader], ROOT)
        self.assertEqual(unrelated["goTests"], [["go", "test", "./internal/observability"]])

    def test_repository_reader_covers_runtime_and_test_only_changes_uncached(self):
        audits = repository_consumers()
        owner = pkg("domain")
        for name, scope, builds in [("impl.go", "dependency-closure", [["go", "build", "-o", os.devnull, "./domain"]]), ("impl_test.go", "test-only", [])]:
            with self.subTest(name=name):
                path = f"domain/{name}"
                kwargs = {"repository_tests": shadow.REPOSITORY_TEST_CONSUMERS}
                plan = shadow.select([path], [owner, *audits], ROOT, **kwargs)
                self.assertEqual(plan["scope"], scope)
                self.assertEqual(plan["goTests"], [["go", "test", "./domain"], ["go", "test", "-count=1", "./internal/platformsafety", "./internal/releasesourceaudit"]])
                self.assertEqual(plan["goBuilds"], builds)
                self.assertEqual(shadow.select([path], [owner, *audits[1:]], ROOT, **kwargs)["scope"], "full")

    def test_report_keeps_repository_audit_when_the_go_graph_has_no_edge(self):
        with (
            patch.object(shadow, "git_paths", return_value=["domain/impl_test.go"]),
            patch.object(prepush, "changed_files", return_value=["domain/impl_test.go"]),
            patch.object(prepush, "affected_test_commands", return_value=[]),
            patch.object(prepush, "run", return_value=(0, "")),
            patch.object(shadow, "packages_from_stream", return_value=[pkg("domain"), *repository_consumers()]),
            patch.object(prepush, "ROOT", ROOT),
            patch.object(prepush, "git_output", return_value=b"abc\n"),
        ):
            plan = shadow.report("HEAD")
        self.assertEqual(plan["scope"], "test-only")
        self.assertIn(["go", "test", "-count=1", "./internal/platformsafety", "./internal/releasesourceaudit"], plan["goTests"])
        self.assertEqual(plan["goBuilds"], [])

    def test_edge_source_changes_keep_the_configured_group_audit(self):
        group_audit = pkg("internal/declarativerelease")
        for prefix in shadow.EDGE_GROUP_SOURCE_PREFIXES:
            path = prefix.rstrip("/") + "/component"
            with self.subTest(path=path):
                owner = pkg(path)
                plan = shadow.select([path + "/impl.go"], [owner, group_audit], ROOT)
                self.assertEqual(plan["goTests"][-1], ["go", "test", "-count=1", "./internal/declarativerelease"])
                self.assertEqual(shadow.select([path + "/impl.go"], [owner], ROOT)["scope"], "full")
                self.assertEqual(shadow.select([path + "/impl_test.go"], [owner], ROOT)["scope"], "test-only")

    def test_domain_guards_are_runtime_source_edges_without_build_edges(self):
        labels = ["./internal/backupusage", "./internal/buildadmission",
                  "./internal/imagetracking", "./internal/localpvsafety/inventory",
                  "./internal/observationstorage/internal/edgequality", "./internal/oomrightsizing",
                  "./internal/releaseretirement", "./internal/resourcesizing",
                  "./internal/store/internal/apikeypg", "./internal/store/internal/appdomainpg",
                  "./internal/store/internal/appmailpg", "./internal/store/internal/apprelease",
                  "./internal/store/internal/appsshidentity",
                  "./internal/store/internal/billingpausepg",
                  "./internal/store/internal/edgeactivationpg",
                  "./internal/store/internal/edgenetwork",
                  "./internal/store/internal/imagecache", "./internal/store/internal/machines",
                  "./internal/store/internal/managedsshpg",
                  "./internal/store/internal/projectroutepg",
                  "./internal/store/internal/qualityevidence", "./internal/store/internal/runtimepg"]
        audits = [pkg(label.removeprefix("./")) for label in labels]
        guards = shadow.APPLICATION_SOURCE_TEST_CONSUMERS
        options = {"application_source_tests": guards}
        for path in ("internal/unrelated", "cmd/unrelated"):
            with self.subTest(path=path):
                owner = pkg(path)
                plan = shadow.select([path + "/impl.go"], [owner, *audits], ROOT, **options)
                self.assertEqual(plan["goTests"], [["go", "test", "./" + path], ["go", "test", "-count=1", "-run", plan["goTests"][-1][4], *labels]])
                for guard in guards.values():
                    self.assertRegex(guard, plan["goTests"][-1][4])
                self.assertNotRegex("TestUnrelated", plan["goTests"][-1][4])
                self.assertEqual(plan["goBuilds"], [["go", "build", "-o", os.devnull, "./" + path]])
                self.assertEqual(shadow.select([path + "/impl.go"], [owner, audits[0]], ROOT, **options)["scope"], "full")
                self.assertEqual(shadow.select([path + "/impl_test.go"], [owner], ROOT, **options)["scope"], "test-only")

        audits[1]["XTestImports"] = [audits[0]["ImportPath"]]
        plan = shadow.select(["internal/backupusage/impl.go"], audits, ROOT, **options)
        self.assertEqual(plan["goTests"][0], ["go", "test", "-count=1", *labels[:2]])
        self.assertEqual(plan["goTests"][-1][5:], labels[2:])

    def test_declared_source_guards_exist_in_their_packages(self):
        for label, guard in shadow.APPLICATION_SOURCE_TEST_CONSUMERS.items():
            with self.subTest(package=label, guard=guard):
                tests = (prepush.ROOT / label).glob("*_test.go")
                declaration = re.compile(rf"^func {re.escape(guard)}\(\w+ \*testing\.T\)", re.MULTILINE)
                self.assertTrue(any(declaration.search(file.read_text()) for file in tests))

    def test_report_installs_the_domain_source_edges(self):
        with (
            patch.object(shadow, "git_paths", return_value=["internal/anotherdomain/impl.go"]),
            patch.object(prepush, "changed_files", return_value=[]),
            patch.object(prepush, "run", return_value=(0, "")),
            patch.object(shadow, "packages_from_stream", return_value=[
                pkg("internal/anotherdomain"), pkg("internal/backupusage"),
                pkg("internal/buildadmission"), pkg("internal/imagetracking"),
                pkg("internal/localpvsafety/inventory"), pkg("internal/oomrightsizing"),
                pkg("internal/releaseretirement"), pkg("internal/resourcesizing"),
                pkg("internal/store/internal/apikeypg"), pkg("internal/store/internal/appdomainpg"),
                pkg("internal/store/internal/appmailpg"), pkg("internal/store/internal/apprelease"),
                pkg("internal/store/internal/appsshidentity"),
                pkg("internal/store/internal/billingpausepg"),
                pkg("internal/store/internal/edgeactivationpg"),
                pkg("internal/store/internal/edgenetwork"),
                pkg("internal/observationstorage/internal/edgequality"), pkg("internal/store/internal/imagecache"),
                pkg("internal/store/internal/machines"), pkg("internal/store/internal/managedsshpg"),
                pkg("internal/store/internal/projectroutepg"),
                pkg("internal/store/internal/qualityevidence"), pkg("internal/store/internal/runtimepg"),
                *repository_consumers(),
            ]),
            patch.object(prepush, "ROOT", ROOT),
            patch.object(prepush, "git_output", return_value=b"abc\n"),
        ):
            plan = shadow.report("HEAD")
        self.assertEqual(plan["scope"], "dependency-closure")
        self.assertEqual(plan["goTests"][-1][:4], ["go", "test", "-count=1", "-run"])
        for audit, guard in shadow.APPLICATION_SOURCE_TEST_CONSUMERS.items():
            self.assertIn(audit, plan["goTests"][-1])
            self.assertRegex(guard, plan["goTests"][-1][4])
            self.assertNotIn(audit, plan["goBuilds"][0])

    def test_tool_dependency_reaches_the_command_contract_without_an_import(self):
        dep = pkg("render")
        tool = pkg("cmd/fugue-openapi-gen", Imports=["demo/render"])
        contract = pkg("internal/apispec")
        plan = shadow.select(["render/impl.go"], [dep, tool, contract], ROOT)
        self.assertEqual(plan["goTests"], [["go", "test", "./cmd/fugue-openapi-gen", "./render"], ["go", "test", "-count=1", "./internal/apispec"]])
        self.assertEqual(plan["goBuilds"], [["go", "build", "./cmd/fugue-openapi-gen", "./render"]])
        self.assertEqual(shadow.select(["render/impl.go"], [dep, tool], ROOT)["scope"], "full")

    def test_inventory_worker_change_runs_the_independent_build_contract_uncached(self):
        tool = pkg("cmd/fugue-backup-inventory-worker", Imports=["demo/internal/backupinventory"])
        contract = pkg("internal/backupinventory")
        plan = shadow.select(["cmd/fugue-backup-inventory-worker/impl.go"], [tool, contract], ROOT)
        self.assertEqual(plan["goTests"], [["go", "test", "./cmd/fugue-backup-inventory-worker"], ["go", "test", "-count=1", "./internal/backupinventory"]])

    def test_go_test_binary_contract_includes_fixture_test_sources_and_test_imports(self):
        probe = pkg("probe")
        fixture = pkg("internal/sshexecutor", TestImports=["demo/probe"])
        consumer = pkg("internal/sshkube")
        helper = pkg("cmd/fugue-ssh-helper")
        graph = [probe, fixture, consumer, helper]
        for path, owner in (("internal/sshexecutor/impl_test.go", "./internal/sshexecutor"), ("probe/impl.go", "./probe"), ("cmd/fugue-ssh-helper/impl.go", "./cmd/fugue-ssh-helper"),):
            with self.subTest(path=path):
                plan = shadow.select([path], graph, ROOT)
                self.assertIn(owner, plan["goTests"][0])
                self.assertEqual(plan["goTests"][-1], ["go", "test", "-count=1", "./internal/sshkube"])
                self.assertFalse(any("./internal/sshkube" in cmd for cmd in plan["goBuilds"]))
                self.assertEqual(shadow.select([path], [probe, fixture, helper], ROOT)["scope"], "full")
        self.assertEqual(shadow.select(["probe/impl_test.go"], graph, ROOT)["goTests"], [["go", "test", "./probe"]])

    def test_live_target_comparison_fails_wide_when_build_tags_change_consumers(self):
        with tempfile.TemporaryDirectory() as location:
            root = Path(location)
            files = {"go.mod": "module test.example/target-audit\n\ngo 1.22\n", "domain/domain.go": "package domain\nfunc Value() int {return 1}\n", "consumer/base.go": "package consumer\n", "consumer/uses_windows.go": ('package consumer\nimport "test.example/target-audit/domain"\n' 'var value = domain.Value()\n')}
            for name, contents in files.items():
                path = root / name
                path.parent.mkdir(exist_ok=True)
                path.write_text(contents)

            def git(*args):
                subprocess.run(["git", *args], cwd=root, capture_output=True, check=True)

            git("init")
            git("add", ".")
            git("-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "-m", "base")
            (root / "domain/domain.go").write_text(files["domain/domain.go"].replace("return 1", "return 2"))
            with patch.object(prepush, "ROOT", root), patch.object(shadow, "REPOSITORY_TEST_CONSUMERS", set()):
                result = shadow.compare_targets("HEAD", ["linux/amd64", "windows/amd64", "linux/amd64"])
            self.assertEqual(result["disposition"], "full-verification-required")
            self.assertFalse(result["productionAuthorization"])
            linux, windows = result["comparisons"]
            self.assertEqual(linux["profile"]["CGO_ENABLED"], "0")
            self.assertNotIn("./consumer", linux["selection"]["goTests"][0])
            self.assertIn("./consumer", windows["selection"]["goTests"][0])
            self.assertTrue(linux["differencesFromNative"] or windows["differencesFromNative"])
            conservative = shadow.selection_from_comparison(result)
            self.assertEqual(conservative["scope"], "full")
            self.assertEqual(conservative["goTests"], [["go", "test", "-count=1", "./..."]])
            self.assertEqual(conservative["goBuilds"], [["go", "build", "./..."]])
            self.assertEqual(conservative["paths"], ["domain/domain.go"])

    def test_conservative_report_requires_both_artifact_profiles(self):
        native = {"scope": "test-only", "goTests": [["go", "test", "./package"]], "goBuilds": []}
        with patch.object(shadow, "compare_targets", return_value={"native": {"selection": native}, "disposition": "same-selection-across-requested-profiles"}) as compare:
            selected = shadow.conservative_report("exact-base")
        compare.assert_called_once_with("exact-base", ("linux/amd64", "linux/arm64"))
        self.assertEqual(selected["goTests"], native["goTests"])
        self.assertGreaterEqual(selected["elapsedMs"], 0)

    def test_target_comparison_rejects_content_changes_even_if_paths_are_unchanged(self):
        env = '{"GOVERSION":"go1.25.7","GOOS":"darwin","GOARCH":"arm64","CGO_ENABLED":"1","GOFLAGS":""}'
        unchanged_plan = {"scope": "test-only", "baseCommit": "base", "sourceCommit": "source", "paths": ["p/p_test.go"], "goRuntimeOwner": None, "goTests": [], "goBuilds": [], "omittedLegacyPackagesBeforeFallback": []}
        with (
            patch.object(prepush, "git_output", return_value=b"base\n"),
            patch.object(prepush, "run", return_value=(0, env)),
            patch.object(shadow, "snapshot", side_effect=["original", "changed"]),
            patch.object(shadow, "changed_sources", return_value={}) as sources,
            patch.object(shadow, "report_from_sources", return_value=unchanged_plan),
        ):
            with self.assertRaisesRegex(RuntimeError, "source changed during target comparison"):
                shadow.compare_targets("base", ["linux/amd64"])
            sources.assert_called_once_with("base")


if __name__ == "__main__":
    unittest.main()
