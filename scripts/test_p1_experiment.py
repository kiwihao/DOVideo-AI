"""Unit tests for P1-3 offline ablation runner, frozen P0 hash protection, and request ceilings."""

import tempfile
import unittest
from pathlib import Path

from p1_experiment import (
    build_ablation_fixture,
    calculate_request_ceilings,
    p0_frozen_fixture_hashes,
    smoke,
    verify_report_invariants,
)


# Pinned golden hashes from frozen P0 baseline commit faf4c66 (scripts/p0_fixtures.py).
PINNED_P0_INPUT_SHA256 = "fcfbb587e332fbe51646e03e58ef1fe428f14f535f94c1a3f63d50dc7894fede"
PINNED_P0_LABELS_SHA256 = "2d72ebf0b9472e71b45fe6c73988e6fabe7d6056dcd7f69822e32b8fc5f78bd9"


class P1ExperimentTest(unittest.TestCase):
    def test_p0_frozen_fixtures_unchanged(self):
        hashes = p0_frozen_fixture_hashes()
        self.assertEqual(12, hashes["p0InputCases"])
        self.assertEqual(12, hashes["p0LabelCases"])
        self.assertEqual(PINNED_P0_INPUT_SHA256, hashes["p0InputSha256"])
        self.assertEqual(PINNED_P0_LABELS_SHA256, hashes["p0LabelsSha256"])

    def test_reference_budget_ceilings_for_20_tasks(self):
        ceilings = calculate_request_ceilings(tasks=20, max_calls=5, calibration=4)
        self.assertEqual(344, ceilings["nominalFirstPassMax"])
        self.assertEqual(484, ceilings["hardCeiling"])
        with self.assertRaises(ValueError):
            calculate_request_ceilings(tasks=0, max_calls=5, calibration=4)

    def test_fixture_has_long_withheld_correction_over_300s(self):
        fixture = build_ablation_fixture()
        long_task = fixture["tasks"][0]
        segments = long_task["context"]["segments"]
        self.assertGreater(segments[-1]["endMs"], 300_000)
        self.assertEqual([0, 1], long_task["initialSegmentIndices"])
        self.assertIn("三号厅", segments[4]["transcript"])

    def test_smoke_runs_scripted_ablation_end_to_end(self):
        with tempfile.TemporaryDirectory(prefix="dovideo-p1-unit-") as tmp:
            report = smoke(Path(tmp))
            verify_report_invariants(report)
            self.assertEqual("SCRIPTED", report["executionMode"])
            self.assertEqual(12, len(report["cases"]))
            # 3 tasks (1 without rubric): total=3 for every arm, R3 passes 2/3, R0/R1 pass 1/3.
            by_arm = {g["arm"]: g for g in report["groups"]}
            self.assertAlmostEqual(1 / 3, by_arm["R0"]["passRate"])
            self.assertAlmostEqual(1 / 3, by_arm["R1"]["passRate"])
            self.assertAlmostEqual(2 / 3, by_arm["R3"]["passRate"])
            self.assertEqual(1, by_arm["R3"]["skippedNoRubric"])


if __name__ == "__main__":
    unittest.main()
