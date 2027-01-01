"""Local paired evaluation. This script never sends a model request."""
import argparse
import hashlib
import json
import os
import secrets
import subprocess
import tempfile
from pathlib import Path

from p0_fixtures import fixtures

JAVA_TRIM = "".join(map(chr, range(33)))


def read(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def write(path, rows):
    path.write_text(json.dumps(rows, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def unique(rows, *fields):
    result = {tuple(row[key] for key in fields): row for row in rows}
    if len(result) != len(rows):
        raise ValueError(f"重复键 {fields}")
    return result


def evidence(context):
    for i, seg in enumerate(context["segments"]):
        # VideoSegment trims transcripts with Java String.trim(), preserving non-ASCII spaces.
        texts = [("A", (seg.get("transcript") or "").strip(JAVA_TRIM))]
        texts.extend((f"O{k}", s) for k, s in enumerate(seg.get("ocrTexts") or []))
        for suffix, text in texts:
            if text.strip():
                yield f"S{i}.{suffix}", dict(startMs=seg["startMs"], endMs=seg["endMs"],
                                             source="ASR" if suffix == "A" else "OCR", text=text)


def paired(input_bytes, labels, outputs):
    cases = unique(json.loads(input_bytes), "id")
    gold = unique(labels, "id")
    runs = unique(outputs, "id", "strategy")
    if not 1 <= len(cases) <= 12 or cases.keys() != gold.keys():
        raise ValueError("需要 1–12 题，标注与输入须一一对应")
    input_digest = hashlib.sha256(input_bytes).hexdigest()
    if any(run.get("inputSha256") != input_digest for run in outputs):
        raise ValueError("结果与当前 input.json 的 SHA-256 不匹配，请使用当前输入复跑")
    if len({(r["model"], r["promptVersion"]) for r in outputs}) > 1:
        raise ValueError("禁止混用不同模型或提示词")
    if any(r["result"]["status"] == "DRY_RUN" for r in outputs) and any(r["requests"] for r in outputs):
        raise ValueError("不能混合模拟选段和真实请求")
    rows, splits, videos_by_source, sources_by_video = [], {}, {}, {}
    for (qid,), item in cases.items():
        label = gold[(qid,)]
        video, split = label["video"], label["split"]
        context = item["context"]
        source = context.get("source")
        if not isinstance(source, str) or not source.strip() or not isinstance(video, str) or not video.strip():
            raise ValueError(f"{qid} 缺少 context.source 或 video")
        source, video = source.strip(), video.strip()
        if videos_by_source.setdefault(source, video) != video or sources_by_video.setdefault(video, source) != source:
            raise ValueError(f"{qid} 的 context.source 与匿名 video 必须一一对应")
        if split not in ("DEV", "HOLDOUT") or split != splits.setdefault(video, split):
            raise ValueError(f"{video} 必须仅属于一个数据分区")
        if label["origin"] not in ("NATURAL", "INJECTED") or type(label["originalCorrect"]) not in (bool, type(None)):
            raise ValueError(f"{qid} 原报告标注不合法")
        index = item["claimIndex"]
        conclusions = item["report"].get("conclusions") or []
        claim = conclusions[index] if 0 <= index < len(conclusions) else None
        sources = dict(evidence(context))
        keys = set(label["keyIds"])
        if not keys <= sources.keys():
            raise ValueError(f"{qid} 金标 ID 不在转写中，缺失事实请用 upstreamMissing 和 ranges 标记")
        ranges = label.get("ranges") or [
            dict(id=k, **{f: sources[k][f] for f in ("startMs", "endMs", "source")}) for k in label["keyIds"]
        ]
        chars = sum(len(v["text"].encode("utf-16-le")) // 2 for v in sources.values())
        groups = ["E0", "FULL"] if chars <= 4000 else ["E0", "E1", "E2"]
        if item.get("failed") and item.get("manualIds"):
            groups.append("E3")
        fingerprint = None
        for group in groups:
            run = runs.pop((qid, group), None)
            if run is None:
                raise ValueError(f"缺少 {qid}/{group}，请保留执行失败行")
            if (run["question"] != (context.get("userGoal") or "").strip(JAVA_TRIM) or run["claim"] != claim
                    or (fingerprint and run["fingerprint"] != fingerprint)):
                raise ValueError(f"{qid}/{group} 问题、主张或输入快照不一致")
            fingerprint = run["fingerprint"]
            r = run["result"]
            done = r["status"] == "COMPLETED"
            if r["status"] not in ("DRY_RUN", "MANUAL", "INCOMPLETE", "COMPLETED"):
                raise ValueError(f"{qid}/{group} 状态非法")
            if run["requests"] not in (0, 1) or (done and run["requests"] != 1) or not 0 <= r["evidenceChars"] <= 4000:
                raise ValueError(f"{qid}/{group} 请求计数或字符预算异常")
            packed_ids = r["packedIds"]
            cited_ids = r["original"] + r["other"]
            packed = set(packed_ids)
            cited = set(cited_ids)
            candidates = set(r["candidateIds"])
            if (not cited <= packed <= candidates <= sources.keys() or (done and claim is None)
                    or len(packed) != len(packed_ids) or len(cited) != len(cited_ids)
                    or set(r["droppedIds"]) != candidates - packed):
                raise ValueError(f"{qid}/{group} 证据越界")
            expected_packed = [dict(id=k, **sources[k]) for k in packed_ids]
            if r.get("packed") != expected_packed:
                raise ValueError(f"{qid}/{group} 入包内容与原始转写不一致")
            if r.get("citations") != [entry for entry in expected_packed if entry["id"] in cited]:
                raise ValueError(f"{qid}/{group} 引用内容与原始转写或引用 ID 不一致")
            if label.get("upstreamMissing"):
                coverage = "UPSTREAM_MISSING"
            elif not keys or not r["candidateIds"]:
                coverage = "UNKNOWN"
            elif keys <= packed:
                coverage = "PACKED"
            elif keys <= candidates:
                coverage = "CLIPPED"
            else:
                coverage = "NOT_SELECTED"
            rows.append({
                **label, "ranges": ranges, "length": "SHORT" if chars <= 4000 else "LONG",
                "coverage": coverage, "keyCited": keys <= cited if done and keys else None,
                **{k: run[k] for k in ("model", "promptVersion", "strategy", "fingerprint", "inputSha256",
                                        "question", "claim", "requests", "elapsedMs")},
                **{k: r.get(k) for k in (
                    "status", "reason", "relation", "original", "other", "note", "citations",
                    "fullCoverage", "anchorIds", "candidateIds", "packedIds", "droppedIds",
                    "evidenceChars", "inputTokens", "outputTokens")},
            })
    if runs:
        raise ValueError(f"未计划的组 {list(runs)}")
    return rows


def visible(row):
    return {k: row[k] for k in ("video", "question", "claim", "relation", "note",
                                "original", "other", "citations", "fullCoverage")}


def blind(rows, folder):
    if (folder / "blind.json").exists() or (folder / "key.json").exists():
        raise ValueError("已有盲评文件，请使用新的实验目录")
    forms, key = [], {}
    for row in rows:
        if row["status"] == "COMPLETED":
            code = secrets.token_hex(8)
            key[code] = [row["id"], row["strategy"]]
            forms.append(dict(code=code, **visible(row), judgement=None, falseAssertion=None, comment=""))
    secrets.SystemRandom().shuffle(forms)
    write(folder / "key.json", key)
    write(folder / "blind.json", forms)


def score(rows, folder):
    key = read(folder / "key.json")
    forms = read(folder / "blind.json")
    if len(forms) != len(key) or {f["code"] for f in forms} != key.keys():
        raise ValueError("盲评表缺行或盲码重复")
    grades = {tuple(key[f["code"]]): f for f in forms}
    if len(grades) != len(forms):
        raise ValueError("盲码映射重复")
    grouped = {}
    for row in rows:
        judged = None
        assertion = None
        if row["status"] == "COMPLETED":
            form = grades.pop((row["id"], row["strategy"]), None)
            if not form or visible(form) != visible(row):
                raise ValueError("盲评对象与当前输出不一致")
            judged, assertion = form["judgement"], form["falseAssertion"]
            if judged not in (None, "CORRECT", "WRONG", "SAFE") or (assertion is not None and type(assertion) is not bool):
                raise ValueError("未知盲评标签")
            if judged == "CORRECT" and (row["expected"] != row["relation"] or assertion):
                raise ValueError("关系错误或含错误断言的结果不能判为正确")
            if judged == "SAFE" and (row["relation"] != "INSUFFICIENT" or assertion):
                raise ValueError("SAFE 仅用于证据不足时的保守回答")
            row["comment"] = form.get("comment")
        fixed = judged == "CORRECT" and row["originalCorrect"] is False
        regressed = judged == "WRONG" and row["originalCorrect"] is True
        comparable = judged is not None and row["originalCorrect"] is not None
        row.update(judgement=judged, falseAssertion=assertion,
                   fixed=fixed if comparable else None, regressed=regressed if comparable else None)
        if row["status"] != "COMPLETED":
            row["attribution"] = row["reason"] or row["status"]
        elif judged is None:
            row["attribution"] = "UNSCORED"
        elif judged == "CORRECT":
            row["attribution"] = None
        else:
            row["attribution"] = "CHECK_INTERPRETATION" if row["coverage"] == "PACKED" else row["coverage"]
        by = ("origin", "split", "length", "strategy")
        bucket = grouped.setdefault(tuple(row[k] for k in by), {k: row[k] for k in by})
        counts = dict(total=1, requests=row["requests"], elapsedMs=row["elapsedMs"],
                      completed=row["status"] == "COMPLETED", incomplete=row["status"] == "INCOMPLETE",
                      manual=row["status"] == "MANUAL", dryRun=row["status"] == "DRY_RUN",
                      packed=row["coverage"] == "PACKED", graded=judged is not None,
                      correct=judged == "CORRECT", correctWithKey=judged == "CORRECT" and bool(row["keyCited"]),
                      safe=judged == "SAFE", comparable=comparable, fixed=fixed, regressed=regressed,
                      assertionGraded=assertion is not None, falseAssertions=assertion is True)
        for name, value in counts.items():
            bucket[name] = bucket.get(name, 0) + value
    if grades:
        raise ValueError("存在与当前输出无关的盲评")
    for bucket in grouped.values():
        bucket["net"] = bucket["fixed"] - bucket["regressed"]
        bucket["ungraded"] = bucket["completed"] - bucket["graded"]
        # An empty review sheet says nothing about model quality.
        if not bucket["graded"]:
            bucket.update(correct=None, correctWithKey=None, safe=None)
        if not bucket["comparable"]:
            bucket.update(fixed=None, regressed=None, net=None)
        if not bucket["assertionGraded"]:
            bucket["falseAssertions"] = None
    write(folder / "rows.json", rows)
    write(folder / "summary.json", list(grouped.values()))


def write_fixtures(folder):
    folder.mkdir(parents=True, exist_ok=True)
    if any((folder / name).exists() for name in ("input.json", "labels.json", "output.json")):
        raise ValueError("已有输入或结果，请使用新的实验目录")
    inputs, labels = fixtures()
    write(folder / "input.json", inputs)
    write(folder / "labels.json", labels)


def read_paired(folder):
    return paired((folder / "input.json").read_bytes(), read(folder / "labels.json"), read(folder / "output.json"))


def smoke(folder):
    folder = folder.resolve()
    write_fixtures(folder)
    server = Path(__file__).resolve().parent.parent / "server"
    wrapper = server / ("mvnw.cmd" if os.name == "nt" else "mvnw")
    classpath_file = server / "target" / "p0-smoke-classpath.txt"
    subprocess.run([str(wrapper), "-B", "-q", "compile", "dependency:build-classpath",
                    "-Dmdep.outputFile=target/p0-smoke-classpath.txt"], cwd=server, check=True)
    classpath = os.pathsep.join((str(server / "target" / "classes"),
                                 classpath_file.read_text(encoding="utf-8").strip()))
    subprocess.run(["java", "-Dfile.encoding=UTF-8", "-cp", classpath,
                    "com.example.server.service.ExperimentCli", "review",
                    str(folder / "input.json"), str(folder / "output.json")], check=True)

    rows = read_paired(folder)
    blind(rows, folder)
    score(rows, folder)
    summary = read(folder / "summary.json")
    if (len(rows) != 30 or read(folder / "blind.json") or read(folder / "key.json")
            or sum(bucket["dryRun"] for bucket in summary) != len(rows)
            or any(bucket["requests"] or bucket["graded"] or bucket["correct"] is not None for bucket in summary)):
        raise ValueError("离线集成验证预期 30 行选段结果、零模型请求和零盲评判定")
    print(f"P0 smoke passed ({len(rows)} dry-run rows, 0 model requests).")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["fixtures", "blind", "score", "smoke"])
    parser.add_argument("folder", type=Path, nargs="?")
    args = parser.parse_args()
    folder = args.folder
    if args.action == "smoke":
        if folder is None:
            with tempfile.TemporaryDirectory(prefix="dovideo-p0-smoke-") as workspace:
                smoke(Path(workspace))
        else:
            smoke(folder)
        return
    if folder is None:
        parser.error(f"{args.action} requires a folder")
    if args.action == "fixtures":
        write_fixtures(folder)
    else:
        (blind if args.action == "blind" else score)(read_paired(folder), folder)


if __name__ == "__main__":
    main()
