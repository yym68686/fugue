from pathlib import Path
import tempfile
import unittest

from scripts import script_tests


class ScriptOwnership(unittest.TestCase):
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

    def test_wire_policy_is_exercised_at_the_fleet_boundary(self):
        self.assertEqual(set(script_tests.affected(["internal/releasequery/edge_v1.json"])), set(script_tests.FLEET))
        self.assertTrue(set(script_tests.FLEET).issubset(script_tests.modules(script_tests.ROOT)))
