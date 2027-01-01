"""Tests use synthetic Java responses. No network or credentials."""
import copy
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import p0_experiment as lab


def output(case, strategy, packed, relation=None, status="COMPLETED", **changes):
    entries = dict(lab.evidence(case["context"]))
    ids = packed.split()
    cited = ids if relation and relation != "INSUFFICIENT" else []
    result = dict(status=status, reason="TEST", relation=relation, original=cited[:1], other=cited[1:],
                  citations=[dict(id=k, **entries[k]) for k in cited], fullCoverage=len(ids) == len(entries),
                  packed=[dict(id=k, **entries[k]) for k in ids], packedIds=ids,
                  candidateIds=ids, droppedIds=[], note="测试",
                  evidenceChars=sum(len(entries[k]["text"].encode("utf-16-le")) // 2 for k in ids))
    result.update(changes)
    return dict(id=case["id"], strategy=strategy, model="mock", promptVersion="test", fingerprint="test",
                question=case["context"]["userGoal"], claim=case["report"]["conclusions"][0],
                requests=int(status != "DRY_RUN"), elapsedMs=1, result=result)


def bind(runs, data):
    return [dict(run, inputSha256=hashlib.sha256(data).hexdigest()) for run in runs]


def paired(cases, labels, runs):
    data = json.dumps(cases, ensure_ascii=False).encode()
    return lab.paired(data, labels, bind(runs, data))


class ExperimentTest(unittest.TestCase):
    def setUp(self):
        self.cases, self.labels = lab.fixtures()
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.folder = Path(temp.name)

    def test_fixtures_and_dry_run(self):
        self.assertEqual(12, len(self.cases))
        self.assertEqual(4, len({r["video"] for r in self.labels}))
        for case in self.cases:
            self.assertEqual({"id", "context", "report", "claimIndex", "failed", "manualIds"}, set(case))
        for label in self.labels:
            for field in ("required", "forbidden"):
                self.assertIsInstance(label[field], list)
                self.assertTrue(label[field])
                self.assertTrue(all(isinstance(item, str) and item.strip() for item in label[field]))
        runs = [output(case, group, "", status="DRY_RUN")
                for i, case in enumerate(self.cases)
                for group in (("E0", "FULL") if i < 6 else ("E0", "E1", "E2"))]
        rows = paired(self.cases, self.labels, runs)
        lab.blind(rows, self.folder)
        self.assertEqual([], lab.read(self.folder / "blind.json"))
        lab.score(rows, self.folder)
        self.assertEqual(30, len(rows))
        self.assertTrue(all(b["net"] is None and b["correct"] is None and b["requests"] == 0
                            for b in lab.read(self.folder / "summary.json")))

    def test_blind_corrections_regressions_and_incomplete(self):
        a, b, c = self.cases[:3]
        runs = [output(a, "E0", "S0.A", "INSUFFICIENT"),
                output(a, "FULL", "S0.A S1.A S1.O0", "SUPERSEDED"),
                output(b, "E0", "S0.A", "SUPPORTED"),
                output(b, "FULL", "S0.A S1.A S1.O0", "SUPERSEDED"),
                output(c, "E0", "S0.A", status="INCOMPLETE", reason="TIMEOUT"),
                output(c, "FULL", "S0.A S1.A S1.O0", status="MANUAL")]
        rows = paired(self.cases[:3], self.labels[:3], runs)
        lab.blind(rows, self.folder)
        path = self.folder / "blind.json"
        forms = lab.read(path)
        self.assertEqual(4, len(forms))
        for f in forms:
            self.assertFalse({"strategy", "expected", "keyIds", "model"} & f.keys())
            if f["relation"] == "INSUFFICIENT":
                f.update(judgement="SAFE", falseAssertion=False)
            elif f["relation"] == "SUPERSEDED":
                wrong = "最初" in f["claim"]
                f.update(judgement="WRONG" if wrong else "CORRECT", falseAssertion=wrong)
        lab.write(path, forms[::-1])
        lab.score(rows, self.folder)
        e0, full = lab.read(self.folder / "summary.json")
        self.assertEqual((1, 1, 1), (e0["safe"], e0["incomplete"], e0["ungraded"]))
        self.assertEqual((1, 1, 0, 1, 1, 1), (full["fixed"], full["regressed"], full["net"],
                                             full["manual"], full["falseAssertions"], full["correctWithKey"]))
        self.assertEqual("TIMEOUT", rows[4]["attribution"])
        self.assertIsNone(rows[4]["fixed"])
        self.assertIsNone(rows[4]["inputTokens"])
        with self.assertRaises(ValueError):
            lab.blind(rows, self.folder)
        lab.write(path, forms[1:])
        with self.assertRaises(ValueError):
            lab.score(rows, self.folder)

    def test_coverage_and_failure_only_e3(self):
        case, label = self.cases[6], self.labels[6]
        runs = [output(case, "E0", "S0.A", "SUPPORTED"),
                output(case, "E1", "S0.A", "SUPPORTED", candidateIds=["S0.A", "S11.O0"], droppedIds=["S11.O0"]),
                output(case, "E2", "S0.A S11.O0", "SUPERSEDED"),
                output(case, "E3", "S0.A S11.O0", "SUPERSEDED")]
        with self.assertRaises(ValueError):
            paired([case], [label], runs)
        case.update(failed=True, manualIds=["S11.O0"])
        rows = paired([case], [label], runs)
        self.assertEqual(["NOT_SELECTED", "CLIPPED", "PACKED", "PACKED"], [r["coverage"] for r in rows])
        label.update(upstreamMissing=True, keyIds=[], ranges=[dict(startMs=0, endMs=60000, source="OCR")])
        self.assertEqual("UPSTREAM_MISSING", paired([case], [label], runs)[0]["coverage"])

    def test_missing_duplicate_out_of_scope_and_mixed_models(self):
        case = self.cases[0]
        a = output(case, "E0", "S0.A", "SUPPORTED")
        b = output(case, "FULL", "S0.A S1.A S1.O0", "SUPERSEDED")
        for bad in ([a], [a, a, b], [a, dict(b, requests=2)], [a, dict(b, model="other")],
                    [a, dict(b, result=dict(b["result"], other=["S99.A"]))],
                    [a, dict(b, fingerprint="different")], [a, dict(b, question="换个问法")]):
            with self.assertRaises(ValueError):
                paired([case], self.labels[:1], bad)

    def test_utf16_boundary_and_video_split(self):
        case = self.cases[0]
        case["context"]["segments"][0]["transcript"] = "😀" * 2000
        a = [output(case, group, "S0.A", "SUPPORTED") for group in ("E0", "E1", "E2")]
        self.assertEqual("LONG", paired([case], self.labels[:1], a)[0]["length"])
        self.labels[1]["split"] = "HOLDOUT"
        with self.assertRaisesRegex(ValueError, "数据分区"):
            paired(self.cases[:2], self.labels[:2], a)

    def test_output_requires_exact_input_file_even_when_visible_evidence_is_unchanged(self):
        case, label = self.cases[6], self.labels[6]
        input_path = self.folder / "input.json"
        lab.write(input_path, [case])
        lab.write(self.folder / "labels.json", [label])
        runs = [output(case, group, "S0.A", "SUPPORTED") for group in ("E0", "E1", "E2")]
        output_path = self.folder / "output.json"
        lab.write(output_path, runs)
        with self.assertRaisesRegex(ValueError, "SHA-256"):
            lab.read_paired(self.folder)
        lab.write(output_path, bind(runs, input_path.read_bytes()))
        self.assertEqual(3, len(lab.read_paired(self.folder)))

        changed_segment, changed_report = copy.deepcopy(case), copy.deepcopy(case)
        changed_segment["context"]["segments"][5]["transcript"] += "未入包证据变动"
        changed_report["report"]["evidence"][0]["content"] += "旧引文变动"
        for changed in (changed_segment, changed_report):
            lab.write(input_path, [changed])
            with self.assertRaisesRegex(ValueError, "SHA-256"):
                lab.read_paired(self.folder)

    def test_source_and_video_are_bijective_across_the_split(self):
        cases = self.cases[:2]
        labels = self.labels[:2]
        runs = [output(case, group, "S0.A", "SUPPORTED")
                for case in cases for group in ("E0", "FULL")]
        labels[1].update(video="other-alias", split="HOLDOUT")
        with self.assertRaisesRegex(ValueError, "一一对应"):
            paired(cases, labels, runs)

        labels[1].update(video=labels[0]["video"], split=labels[0]["split"])
        cases[1]["context"]["source"] = "different-source"
        with self.assertRaisesRegex(ValueError, "一一对应"):
            paired(cases, labels, runs)

    def test_packed_and_citations_must_match_the_timeline(self):
        case, label = self.cases[0], self.labels[0]
        original = output(case, "E0", "S0.A", "SUPPORTED")
        full = output(case, "FULL", "S0.A S1.A S1.O0", "SUPERSEDED")
        self.assertEqual(2, len(paired([case], [label], [original, full])))

        for field in ("packed", "citations"):
            for bad in (None, []):
                with self.subTest(field=field, bad=bad):
                    broken = copy.deepcopy(original)
                    if bad is None:
                        broken["result"].pop(field)
                    else:
                        broken["result"][field] = bad
                    with self.assertRaisesRegex(ValueError, "入包内容|引用内容"):
                        paired([case], [label], [broken, full])
            for member, bad in (("text", "伪造的事实"), ("startMs", 42),
                                ("endMs", 42), ("source", "OCR")):
                with self.subTest(field=field, member=member):
                    broken = copy.deepcopy(original)
                    broken["result"][field][0][member] = bad
                    with self.assertRaisesRegex(ValueError, "入包内容|引用内容"):
                        paired([case], [label], [broken, full])

        broken = copy.deepcopy(full)
        broken["result"]["other"].pop()
        with self.assertRaisesRegex(ValueError, "引用内容"):
            paired([case], [label], [original, broken])

if __name__ == "__main__":
    unittest.main()
