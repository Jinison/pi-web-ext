"""Tests for evidence integrity; these never stand in for product screenshots."""
import base64
import importlib.util
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

SPEC = importlib.util.spec_from_file_location("qa_evidence", Path(__file__).parent / "qa/evidence.py")
evidence = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(evidence)


class EvidenceTests(unittest.TestCase):
    def test_init_uses_unique_run_directories(self):
        with tempfile.TemporaryDirectory() as td, mock.patch.object(evidence, "ROOT", Path(td)), \
                mock.patch.object(evidence, "git", return_value="test"), mock.patch.object(evidence, "fingerprint", return_value={}):
            (Path(td) / "tests/artifacts/qa").mkdir(parents=True)
            a = evidence.init("a")
            b = evidence.init("b")
            self.assertNotEqual(a, b)
            self.assertTrue((a / "raw").is_dir())
            self.assertEqual(evidence.load(a / "manifest.json")["schema"], "pi.qa.run.v1")

    def test_suite_refuses_overwriting_previous_results(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td)
            evidence.dump(path / "unit-results.json", {"kept": True})
            with self.assertRaisesRegex(ValueError, "already recorded"):
                evidence.run_suite(path)
            self.assertEqual(evidence.load(path / "unit-results.json"), {"kept": True})

    def test_annotation_keeps_raw_png_unchanged_and_escapes_label(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td)
            raw = path / "source.png"
            raw.write_bytes(base64.b64decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+j9JkAAAAASUVORK5CYII="))
            before = raw.read_bytes()
            evidence.svg_annotation(raw, path / "out.svg", {"caseId": "self-test", "status": "PASS",
                "annotations": [{"x": 0, "y": 0, "w": 1, "h": 1, "label": "<unsafe>"}]})
            self.assertEqual(before, raw.read_bytes())
            text = (path / "out.svg").read_text()
            self.assertIn("&lt;unsafe&gt;", text)
            self.assertNotIn("<unsafe>", text)
            self.assertIn("data:image/png;base64,", text)

    def test_unexecuted_and_missing_evidence_never_default_to_pass(self):
        with tempfile.TemporaryDirectory() as td:
            run = Path(td)
            for name in ("cases", "logs", "annotated"):
                (run / name).mkdir()
            evidence.dump(run / "manifest.json", {"runId": "test", "label": "self-test", "gitCommit": "x", "branch": "x", "sourceHashes": {}})
            evidence.dump(run / "cases/001-UI.json", {"caseId": "UI", "title": "no screenshot", "status": "PASS", "annotations": [], "screenshot": None, "assertions": [{"name": "DOM check", "passed": True}]})
            matrix = [{"id": "UI", "area": "ui", "scenario": "missing image", "layer": "browser"},
                      {"id": "remote", "area": "remote", "scenario": "not executed", "layer": "external", "plannedStatus": "PASS"},
                      {"id": "unit", "area": "unit", "scenario": "missing test", "layer": "unit", "tests": ["absent.test"]}]
            with mock.patch.object(evidence, "load", side_effect=lambda p: matrix if Path(p).name == "scenarios.json" else json.loads(Path(p).read_text())), \
                    mock.patch.object(evidence, "fingerprint", return_value={}):
                evidence.build_report(run)
            coverage = evidence.load(run / "coverage.json")
            self.assertEqual([r["status"] for r in coverage], ["EVIDENCE_MISSING", "NOT_RUN", "MISSING_TEST"])
            self.assertEqual(coverage[0]["layer"], "browser")
            self.assertFalse(evidence.load(run / "summary.json")["releaseReady"])

    def test_failing_case_is_recorded_with_traceback(self):
        class Broken(unittest.TestCase):
            def runTest(self):
                self.fail("evidence test sentinel")
        result = unittest.TextTestRunner(stream=io.StringIO(), resultclass=evidence.EvidenceResult).run(unittest.TestSuite([Broken()]))
        self.assertFalse(result.wasSuccessful())
        self.assertEqual(result.records[0]["status"], "FAIL")
        self.assertIn("evidence test sentinel", result.records[0]["detail"])
