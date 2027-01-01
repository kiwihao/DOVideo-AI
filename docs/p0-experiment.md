# 单句复核的配对实验

要检验的问题是，同一条结论只改变可见证据，能否多纠正错误，同时少误改原本正确的说法。E0 只复读原引文所在段的 ASR 和 OCR。原 Critic 看到的是整份草稿和计划，两者的结果分开记录。

## 先复跑离线选段

在仓库根目录用 PowerShell 运行。需要 Python 3、JDK 21 和 Maven Wrapper 的项目依赖。首轮可用全新临时目录，后续保留原目录作对照。

```powershell
$dir = Join-Path $env:TEMP ("p0-" + [guid]::NewGuid())
python -B scripts/p0_experiment.py fixtures $dir
.\scripts\p0.ps1 review "$dir/input.json" "$dir/output.json"
python -B scripts/p0_experiment.py blind $dir
python -B scripts/p0_experiment.py score $dir
Get-Content "$dir/summary.json" -Raw -Encoding UTF8
python -B -m unittest discover -s scripts -p "test_p0_*.py" -v
```

这 12 题都是人为构造的对照，原 Critic 未运行。v1 复用仓库活动通知样例，v2 组合音画冲突、未知售价和同段改口。v3、v4 用重复的中间段撑长输入，分别保留条件未生效、无关更正、变更后恢复及隐式延期。调试和留出按视频分开。所有模板都公开，合成留出只适合回归，无法证明真实视频上的泛化能力。

六道短题各跑 E0 与全文 FULL，六道长题各跑 E0、末尾两段 E1 和更正词优先两段 E2。总计 30 行。默认只运行 Java 选段，零模型请求，`blind.json` 为空。重点比较 q07 画面更正、q10 一号厅改三号厅又改回一号厅、q11 周五仍接受报名。关键证据进入输入包与模型正确判断分别统计。

下表是这次运行的**植入题证据覆盖**。✓ 表示该题标注的所有 keyIds 都在 packedIds 中，× 表示未收齐，横线表示没有该组。全部 30 行均为 DRY_RUN，不能据此比较模型正确率、误改数或实际费用。

| 题号 | 检查点 | E0 | FULL | E1 | E2 |
|---|---|---|---|---|---|
| q01 | 一号厅已更正为三号厅 | × | ✓ | — | — |
| q02 | 最初通知仍成立 | ✓ | ✓ | — | — |
| q03 | 换厅后时间不变 | × | ✓ | — | — |
| q04 | 同段口播与画面日期冲突 | ✓ | ✓ | — | — |
| q05 | 价格没有公布 | ✓ | ✓ | — | — |
| q06 | 同段改口，共用一个 ID | ✓ | ✓ | — | — |
| q07 | 画面上的更正 | × | — | × | ✓ |
| q08 | 停电预案未启动 | × | — | × | ✓ |
| q09 | 无关更正不影响签到 | ✓ | — | ✓ | ✓ |
| q10 | 一号厅改三号厅又恢复 | × | — | × | × |
| q11 | 隐式延长报名时间 | × | — | ✓ | × |
| q12 | 取消茶歇 | × | — | × | ✓ |

长题中 E1 收齐 2/6，E2 收齐 4/6。q11 的 E2 选中茶歇取消和菜单更新，丢失没有更正词的截止日。q10 两者都缺恢复安排的证据。q06 即使收齐，单个 ID 也无法提供两条独立时序证据。

## 真实输入和盲评

1. 在仓库外新建受控实验目录。先看有权使用的原片，标注事实和不能断言的内容，再对照转写、实际生成输入、报告和 Critic。锁定调试集策略后才运行留出集。保留失败题和原始输出，不要把原片、转写、模型输入或盲码表提交到 Git。
2. 依照夹具里两个 JSON 数组的结构准备文件。`input.json` 每题保存唯一 id、原始 context、report、从零开始的 claimIndex、failed=false 和 manualIds=[]。Java 只读取该文件。将原报告结论手动改错时，务必改标为 INJECTED。先筛查原始生成失败的题，单列报告失败数。没有结论的报告无法进入单句配对。
3. `labels.json` 只供评测方使用。每行记录相同 id、匿名 video、origin（NATURAL 或 INJECTED）、split（DEV 或 HOLDOUT）、originalCorrect、originalCritic、expected、keyIds、required、forbidden。两个原始判断用布尔值，未知用 null。expected 取 SUPPORTED、SUPERSEDED、CONFLICT、INSUFFICIENT 或 MANUAL。keyIds 填一个最小必要证据集合，全部命中才算覆盖。`required` 和 `forbidden` 统一使用非空字符串数组（只写视频事实与禁止断言，等价表述等评分备注另放独立字段，避免与事实混淆）。`S0.A` 和 `S0.O0` 指第一个分段的语音和第一条 OCR。原片有依据而转写缺失时另填 `upstreamMissing: true`、`keyIds: []` 和原片 `ranges` 数组，每项给出 startMs、endMs 和 source。
4. 仅在已配置本地兼容模型且确认预算后，使用 `P0_MODEL` 和 `P0_BASE_URL` 设置本机模型名和回环地址，在上述 review 命令末尾追加 `--live`。每题每组最多请求一次，最长 15 秒，证据正文上限 4,000 个 Java 字符。模型 Token 另记，未返回时为 null。12 题含 E3 在内至多 48 次，原报告成本另计。
5. 执行 blind，把 `blind.json` 和可核查的原始材料交给评审，保留 `key.json`、`labels.json` 和 `output.json`。盲表随机打乱并隐藏组名，所见范围和引文仍可能暗示组别。只修改 judgement、falseAssertion 和 comment。核对主张、事件、时序、生效条件与引用内容后，判为 CORRECT 或 WRONG。缺关键证据而保守回答时用 SAFE。只有原题确实证据不足，拒答才可判 CORRECT。错误事实断言单独标记 true 或 false，未判一律留 null。
6. 执行 score。首次真实复核只运行基础组，保留 `failed=false` 和 `manualIds=[]`。补做 E3 时，复制 input 和 labels 到新目录，只为选中的失败题设置 `failed=true` 和 `manualIds`。用 `review 新输入 新输出 --live 旧output.json` 引用基础组输出，只指定原段以外最多两个分段的证据。E3 在新目录盲评和单列分析，原评分保留归档。

## 读结果

- `rows.json` 一题一组。盲评和评分会按照 `input.json` 校验每条入包证据和引用的 ID、原文、时间与来源。coverage 区分原片事实在转写中缺失（UPSTREAM_MISSING）、未选中（NOT_SELECTED）、选中后因预算舍弃（CLIPPED）、已入包（PACKED）及未知。PACKED 仅说明构建了输入包，实际请求另查 requests。入包仍判错时，CHECK_INTERPRETATION 提醒复核模型理解和标注，不能单凭命中确诊原因。
- `summary.json` 按来源、分区、长短和策略分开汇总。total 保留所有题。DRY_RUN、MANUAL、INCOMPLETE 与已执行未评分的 ungraded 单列，均不算答对。correctWithKey 要求盲判正确且引全标注 ID，其他同义依据可另写评语。fixed 是错变对，regressed 是对变错，SAFE 单列。net 只在原判断和复核判断均已知的 comparable 行上做差。若比较策略的可评分题不同，应回到逐题表核对共同题，不能仅比较净值。错误断言数需同时报告已核验数 assertionGraded。
- 项目选择先看真实原报告的净纠错，再对照 E0。只有留出长题充分、E2 至少比 E1 多答对两题且零误改、零伪造引用、零超预算，才考虑采用 E2。样本少时只报逐题观察。
