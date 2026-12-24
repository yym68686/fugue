from pathlib import Path
import tempfile
import unittest

from scripts import script_tests


class ScriptOwnership(unittest.TestCase):
    def test_relative_consumers_and_unresolved_dynamic_imports(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            scripts = root / "scripts"
            scripts.mkdir()
            (scripts / "tool.py").write_text("")
            (scripts / "reader.py").write_text("from . import tool")
            consumer = scripts / "test_reader.py"
            consumer.write_text("from .reader import check\nTEST_ENVIRONMENT = 'unit'")
            self.assertEqual(script_tests.impact(["scripts/tool.py"], root),
                             {"scripts.test_reader": ("scripts/tool.py", "scripts.reader", "scripts.test_reader")})
            for src in ("import importlib as loader\nloader.import_module(variable)",
                        "from importlib import import_module as load\nload(variable)",
                        "__import__(variable)"):
                with self.subTest(src=src):
                    consumer.write_text("from .reader import check\nTEST_ENVIRONMENT = 'unit'\n" + src)
                    self.assertIsNone(script_tests.impact(["scripts/tool.py"], root))

    def test_sibling_and_indirect_imports_are_selected_and_unknown_inputs_run_all(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            scripts = root / "scripts"
            scripts.mkdir()
            for name, source in {"new": "", "test_new": "", "reader": "from scripts import new",
                                 "test_consumer": "from scripts.reader import read",
                                 "test_other": "", "unknown": ""}.items():
                (scripts / (name + ".py")).write_text(source)
            self.assertEqual(script_tests.affected(["scripts/new.py"], root),
                             ["scripts.test_consumer", "scripts.test_new"])
            self.assertEqual(script_tests.affected(["scripts/test_new.py"], root), ["scripts.test_new"])
            for file in ("scripts/unknown.py", "scripts/removed.py", "Makefile"):
                self.assertEqual(script_tests.affected([file], root), script_tests.modules(root))

    def test_native_publisher_inputs_select_isolated_scope_checks(self):
        for file in ("manager.py", "runtimes.json", "build.sh"):
            with self.subTest(file=file):
                self.assertIn("scripts.test_native_release", script_tests.affected(["deploy/native/" + file]))
        self.assertEqual(script_tests.environment("scripts.test_native_release"), "unit")

    def test_wire_policy_is_exercised_at_the_fleet_boundary(self):
        self.assertEqual(set(script_tests.affected(["internal/releasequery/edge_v1.json"])), set(script_tests.FLEET))
        self.assertTrue(set(script_tests.FLEET).issubset(script_tests.modules(script_tests.ROOT)))

    def test_fleet_declarations_select_local_push_checks(self):
        for name in ("hosts.json", "pairing.json", "gateway-access.json", "policy.json", "enrollment.json", "cluster-ssh.json"):
            with self.subTest(name=name):
                selected = script_tests.affected(["deploy/environments/production/edge-fleet/" + name])
                self.assertIn("scripts.test_edge_fleet", selected)
                self.assertIn("scripts.test_edge_fleet_gateway", selected)
                self.assertIn("scripts.test_edge_host_enrollment", selected)
                self.assertIn("scripts.test_edge_host_ssh", selected)
                self.assertIn("scripts.test_edge_host_checkpoint", selected)
