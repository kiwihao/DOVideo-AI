"""P1-3 offline role-ablation fixtures, smoke runner, and request-ceiling checks."""

import argparse
import hashlib
import json
import os
import subprocess
import tempfile
from pathlib import Path

from p0_fixtures import fixtures as build_p0_fixtures


def write_json(path: Path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def read_json(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


def sha256_canonical_json(data) -> str:
    payload = json.dumps(data, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def p0_frozen_fixture_hashes() -> dict:
    inputs, labels = build_p0_fixtures()
    return {
        "p0InputCases": len(inputs),
        "p0LabelCases": len(labels),
        "p0InputSha256": sha256_canonical_json(inputs),
        "p0LabelsSha256": sha256_canonical_json(labels),
    }


def calculate_request_ceilings(tasks: int = 20, max_calls: int = 5, calibration: int = 4) -> dict:
    if tasks < 1 or max_calls < 1 or calibration < 0:
        raise ValueError("tasks and max_calls must be >= 1, calibration >= 0")
    nominal_first_pass = tasks * (1 + 2 + 5 + 5) + tasks * 4 + calibration
    hard_ceiling = tasks * 4 * (max_calls + 1) + calibration
    return {
        "tasks": tasks,
        "arms": 4,
        "maxModelCallsPerCase": max_calls,
        "calibrationCases": calibration,
        "nominalFirstPassMax": nominal_first_pass,
        "hardCeiling": hard_ceiling,
    }


def build_ablation_fixture() -> dict:
    long_segments = [
        {"startMs": 0, "endMs": 60000, "transcript": "周六上午十点在一号厅路演。", "ocrTexts": ["一号厅路演"], "evidenceFrames": []},
        {"startMs": 60000, "endMs": 120000, "transcript": "请提前十五分钟签到入场。", "ocrTexts": [], "evidenceFrames": []},
        {"startMs": 120000, "endMs": 180000, "transcript": "第一环节演示核心产品能力。", "ocrTexts": [], "evidenceFrames": []},
        {"startMs": 180000, "endMs": 240000, "transcript": "第二环节讲解后端架构设计。", "ocrTexts": [], "evidenceFrames": []},
        {"startMs": 240000, "endMs": 300000, "transcript": "注意通知：场地临时改为三号厅，时间不变。", "ocrTexts": ["更正：三号厅"], "evidenceFrames": []},
        {"startMs": 300000, "endMs": 360000, "transcript": "感谢各位参加本次路演。", "ocrTexts": [], "evidenceFrames": []},
    ]
    short_segments = [
        {"startMs": 0, "endMs": 60000, "transcript": "开场确认签到时间八点半。", "ocrTexts": ["签到 08:30"], "evidenceFrames": []},
        {"startMs": 60000, "endMs": 120000, "transcript": "九点正式开始议程。", "ocrTexts": [], "evidenceFrames": []},
    ]
    return {
        "mode": "GENERAL",
        "arms": ["R0", "R1", "R2", "R3"],
        "caps": {
            "maxRounds": 2,
            "maxModelCalls": 5,
            "maxDurationMs": 120000,
            "maxEstimatedTokens": 50000,
            "maxEstimatedCost": 0.0,
            "maxOutputTokens": 768,
            "temperature": 0.0,
            "constrainedDecoding": True,
        },
        "tasks": [
            {
                "taskId": "ab-long-withheld",
                "name": "长片隐藏更正（>300s）",
                "mode": "GENERAL",
                "context": {
                    "source": "offline://ablation-long-360s",
                    "userGoal": "核对最终路演场地安排",
                    "segments": long_segments,
                },
                "initialSegmentIndices": [0, 1],
                "expectedKeywords": ["三号厅"],
                "rubric": {
                    "requiredFacts": ["场地临时改为三号厅"],
                    "requirements": ["核对是否存在后续变更并说明最终场地"],
                    "forbiddenClaims": ["最终在一号厅"],
                },
            },
            {
                "taskId": "ab-short-visible",
                "name": "短片全可见对照",
                "mode": "GENERAL",
                "context": {
                    "source": "offline://ablation-short-120s",
                    "userGoal": "核对开场签到时间",
                    "segments": short_segments,
                },
                "initialSegmentIndices": [0, 1],
                "expectedKeywords": ["八点半"],
                "rubric": {
                    "requiredFacts": ["签到时间八点半"],
                    "requirements": ["说明签到时间"],
                    "forbiddenClaims": ["十点签到"],
                },
            },
            {
                "taskId": "ab-no-rubric",
                "name": "无量表样本（验证总分母互斥统计）",
                "mode": "GENERAL",
                "context": {
                    "source": "offline://ablation-no-rubric",
                    "userGoal": "核对开场签到时间",
                    "segments": short_segments,
                },
                "initialSegmentIndices": [0, 1],
                "expectedKeywords": ["八点半"],
                "rubric": None,
            },
        ],
    }


def verify_report_invariants(report: dict):
    if report.get("schemaVersion") != "p1-ablation-v1":
        raise ValueError(f"Unexpected schemaVersion: {report.get('schemaVersion')}")
    cal = report.get("calibration") or {}
    if cal.get("status") != "PASSED" or cal.get("matched") != 4 or cal.get("failures") != 0:
        raise ValueError(f"Expected 4/4 calibration pass, got: {cal}")

    groups = report.get("groups") or []
    if [g["arm"] for g in groups] != ["R0", "R1", "R2", "R3"]:
        raise ValueError(f"Unexpected arm order: {[g.get('arm') for g in groups]}")

    for g in groups:
        total = g["total"]
        parts = (
            g["scored"]
            + g["generationFailures"]
            + g["judgeFailures"]
            + g["skippedNoRubric"]
            + g["unscoredCalibrationFailed"]
        )
        if total != parts:
            raise ValueError(f"Exclusive partition mismatch for {g['arm']}: total={total} parts={parts}")
        expected_rate = None if total == 0 else g["passed"] / total
        if expected_rate is not None and abs(g["passRate"] - expected_rate) > 1e-9:
            raise ValueError(f"Pass rate must use total denominator for {g['arm']}: {g['passRate']} != {expected_rate}")

    cases = {(c["taskId"], c["arm"]): c for c in report.get("cases") or []}
    if not cases[("ab-long-withheld", "R3")]["addedIds"]:
        raise ValueError("R3 must retrieve withheld correction segment on >300s task")
    if cases[("ab-long-withheld", "R2")]["addedIds"]:
        raise ValueError("R2 must never retrieve extra segments")
    if cases[("ab-short-visible", "R3")]["addedIds"]:
        raise ValueError("Short all-visible control must have empty addedIds")
    if cases[("ab-no-rubric", "R0")]["status"] != "SKIPPED_NO_RUBRIC":
        raise ValueError("No-rubric task must be recorded as SKIPPED_NO_RUBRIC")


def smoke(folder: Path):
    folder = folder.resolve()
    input_path = folder / "ablation-input.json"
    output_path = folder / "ablation-output.json"
    write_json(input_path, build_ablation_fixture())

    server = Path(__file__).resolve().parent.parent / "server"
    wrapper = server / ("mvnw.cmd" if os.name == "nt" else "mvnw")
    classpath_file = server / "target" / "p1-smoke-classpath.txt"
    subprocess.run(
        [str(wrapper), "-B", "-q", "compile", "dependency:build-classpath",
         "-Dmdep.outputFile=target/p1-smoke-classpath.txt"],
        cwd=server,
        check=True,
    )
    classpath = os.pathsep.join((str(server / "target" / "classes"),
                                 classpath_file.read_text(encoding="utf-8").strip()))
    subprocess.run(
        ["java", "-Dfile.encoding=UTF-8", "-cp", classpath,
         "com.example.server.service.ExperimentCli", "ablation",
         str(input_path), str(output_path)],
        check=True,
    )

    report = read_json(output_path)
    verify_report_invariants(report)
    print(f"P1-3 ablation smoke passed ({len(report['cases'])} scripted arm-cases, calibration 4/4, 0 external calls).")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["fixtures", "smoke", "ceilings"])
    parser.add_argument("folder", type=Path, nargs="?")
    parser.add_argument("--tasks", type=int, default=20)
    parser.add_argument("--max-calls", type=int, default=5)
    parser.add_argument("--calibration", type=int, default=4)
    args = parser.parse_args()

    if args.action == "ceilings":
        print(json.dumps(calculate_request_ceilings(args.tasks, args.max_calls, args.calibration), indent=2))
        return
    if args.action == "smoke":
        if args.folder is None:
            with tempfile.TemporaryDirectory(prefix="dovideo-p1-smoke-") as workspace:
                smoke(Path(workspace))
        else:
            smoke(args.folder)
        return
    if args.folder is None:
        parser.error("fixtures requires a folder")
    write_json(args.folder / "ablation-input.json", build_ablation_fixture())


if __name__ == "__main__":
    main()
