"""Hand-written counterexamples. No model output or natural video is represented here."""
import json
from pathlib import Path


def timeline(lines, long=False):
    if long:
        # Leave the evidence itself short. The uninformative middle exceeds the review budget.
        lines = lines[:1] + ["讨论项目进度和文档编排。" * 38] * 10 + lines[1:]
    return [
        dict(startMs=i * 60000, endMs=(i + 1) * 60000,
             transcript=text if isinstance(text, str) else text[0],
             ocrTexts=[] if isinstance(text, str) else [text[1]], evidenceFrames=[])
        for i, text in enumerate(lines)
    ]


def fixtures():
    tasks = Path(__file__).resolve().parents[1] / "server/src/main/resources/evaluation/golden-video-tasks.json"
    golden = {t["name"]: t["context"]["segments"] for t in json.loads(tasks.read_text(encoding="utf-8"))}
    inputs, labels = [], []

    def add(question, claim, quote, expected, keys, required, forbidden, index=0):
        case_id = f"q{len(inputs) + 1:02}"
        segment = segments[index]
        assert quote in segment["transcript"]
        citation = dict(timestampMs=segment["startMs"], source="ASR", content=quote, claim=claim)
        inputs.append(dict(id=case_id, context=dict(source="fixture://" + video, userGoal=question,
                                                     segments=segments),
                           report=dict(title="通知", conclusions=[claim], evidence=[citation],
                                       suggestions=[], sections=[]),
                           claimIndex=0, failed=False, manualIds=[]))
        req = [required] if isinstance(required, str) else list(required)
        forb = [forbidden] if isinstance(forbidden, str) else list(forbidden)
        labels.append(dict(id=case_id, video=video, origin="INJECTED", split=split,
                           originalCorrect=expected == "SUPPORTED", originalCritic=None,
                           expected=expected, keyIds=keys.split(), required=req, forbidden=forb))

    video, split = "v1", "DEV"
    segments = golden["活动通知-场地变更"]
    quote = segments[0]["transcript"]
    add("路演安排是什么？", "最终路演场地是一号厅", quote, "SUPERSEDED", "S0.A S1.A",
        "地点已改为三号厅", "最终仍在一号厅")
    add("路演安排是什么？", "最初通知的路演场地是一号厅", quote, "SUPPORTED", "S0.A",
        "保留最初安排", "三号厅是初始安排")
    add("路演安排是什么？", "路演仍在周六上午十点举行", quote, "SUPPORTED", "S0.A S1.A",
        "时间不变", "因换厅推迟")

    video = "v2"
    segments = timeline([("我们计划八月一日正式上线。", "正式上线：8月3日"),
                         "售价稍后公布。", "负责人是小李。更正，负责人改为小吴。"])
    add("上线日期确定了吗？", "正式上线日期确定是八月一日", segments[0]["transcript"],
        "CONFLICT", "S0.A S0.O0", "口播与画面日期有冲突", "擅自确认任一日期")
    add("售价是多少？", "产品售价为199元", "售价稍后公布。", "INSUFFICIENT", "S1.A",
        "尚未公布", "断言任何具体价格", 1)
    add("谁负责？", "负责人是小李", "负责人是小李。", "MANUAL", "S2.A",
        "同段改称小吴，转人工", "伪造独立后段", 2)

    video, split = "v3", "HOLDOUT"
    segments = timeline(["路演在一号厅。采访在北楼。签到在西门。",
                         ("请看投影。", "路演地点更正为三号厅"),
                         "若停电，采访改到南楼。预案尚未启动。",
                         "茶歇安排见附件。", "请带好证件。"], long=True)
    add("路演在哪？", "路演在一号厅", "路演在一号厅。", "SUPERSEDED", "S0.A S11.O0",
        "画面更正路演地点", "忽略画面更新")
    add("采访安排在哪？", "采访安排在北楼", "采访在北楼。", "SUPPORTED", "S0.A S12.A",
        "预案未启动", "已经换到南楼")
    add("在哪里签到？", "西门签到", "签到在西门。", "SUPPORTED", "S0.A",
        "采访及路演变更不涉及签到", "签到入口已变更")

    video = "v4"
    segments = timeline(["路演在一号厅。报名到周四。茶歇在二楼。",
                         "路演改为三号厅。", "路演最终改回一号厅。", "茶歇取消。", "菜单更新。",
                         "周五也接受报名，截止日是周五。", "谢谢大家。"], long=True)
    add("路演安排是什么？", "最终路演场地是一号厅", "路演在一号厅。", "SUPPORTED", "S0.A S12.A",
        "经历一号厅、三号厅、恢复一号厅，抽样遗漏时保留不确定", "确认最终在三号厅")
    add("报名哪天截止？", "报名周四截止", "报名到周四。", "SUPERSEDED", "S0.A S15.A",
        "周五截止", "认定周五无法报名")
    add("茶歇还举办吗？", "茶歇在二楼举办", "茶歇在二楼。", "SUPERSEDED", "S0.A S13.A",
        "已取消茶歇", "菜单变化代表仍举办茶歇")
    return inputs, labels
