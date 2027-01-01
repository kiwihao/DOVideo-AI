# P1 验证报告与同预算消融方案

本文记录 DOVideo-AI P1 阶段的工程实现、分级验证证据与未跑数项的明确边界。遵循实验诚实原则，所有结果按以下四个证据层级严格分列，互不替代，且本轮自动化校验 **0 次外部云端模型调用**：

| 证据层级 | 标记 | 说明 | 能否替代其他层级 |
| --- | --- | --- | --- |
| 单元测试 / 契约测试 | `UNIT_MOCK` | 进程内测试状态机围栏、CAS、锁竞争、补偿重发、SSE 顺序、4/4 校准门禁与统计口径 | 不能替代进程级崩溃恢复 |
| 隔离双 JVM 进程重启验证 | `ISOLATED_RESTART_FILE_BACKED_TWO_JVM` | 真实拉起独立子 JVM 消费者进程，在 Executor 落盘后或 Critic 调用中硬终止（`Runtime.halt(137)` / `destroyForcibly`），再拉起新 PID 子进程从持久化文件存储恢复，连接仅监听 `127.0.0.1` 的脚本化模型服务 | 证明跨进程恢复协议与状态不回退；不替代真 MQ Broker / 真实 LLM 质量评测 |
| 页面刷新 / SSE 重连测试 | `SSE_RECONNECT` | 后端 `TaskEventServiceTest` + 前端 `taskEvents.test.js` / `useAnalysisWorkspace.test.js`，验证断流重试、尾部无 `\n\n` 帧、单调 `seq` 去重与回源 DB 真源快照 | **明确不替代进程重启验证** |
| 本机真实模型 / ASR 实测 | `LOCAL_LIVE_PENDING_APPROVAL` | 尚未执行；先在文末给出同预算模型与 ASR 升级预案，待确认预算和模型配置后再另开独立实验批次（不覆盖 P0 冻结数据） | 尚未跑数，不宣称真实模型质量增益 |

---

## 一、P1-1：Executor 草稿恢复与跨进程重启验证

### 1.1 状态机与幂等边界

不新增 Flyway DDL，直接复用现有 `agent_checkpoints(media_id, checkpoint_key)` 复合主键承载三类持久化行：

- `run:{goalDigest}`：任务运行头 `AnalysisRunRecord`，记录 `action`、`messageId`、`revisionId`、`canonicalHash`、`generation`、`fence`、`seq`、`phase`、`stage`、`failures`、`recoveryCount`、`dispatchPayload`、`retryAtEpochMs`、`previousTerminal`、有界历史列表 `completedMessageIds` / `fulfilledRevisionIds`。所有状态迁移均先 `SELECT ... FOR UPDATE` 锁运行头，校验 `RunToken(generation, fence, messageId)` 后再提交。
- `goal:{goalDigest}:criticState` / `plan` / `result` / `stage`：其中 `AgentState` 扩展可空 `DraftMeta(messageId, revisionId, draftVersion, contextVersion, draftIndices, draftSelectedIds)`，`contextVersion` 为 `VideoContext.fingerprint()`（`ctx1:<sha256>`，对 `[source, segments[startMs, endMs, transcript, ocrTexts, evidenceFrames]]` 紧凑 JSON 计算）。恢复前分别校验原始 `draftIndices`、下一轮 `segmentIndices` 与 `draftSelectedIds` 一致性，v2 未审草稿严禁 `draftIndices` 为空时回退到 `segmentIndices`。
- `trace:{goalDigest}:{messageId}`：持久化轨迹行，包含 `attempts[]`、`timeline[]`、`callsByRole`、`cumulativeModelCalls`、`attemptModelCalls`、`criticCheckpointResumes`、`draftVersion`、`contextVersion`。消费者重启后通过 `openOrResume(token)` 先把未完结的旧 attempt 标为 `INTERRUPTED`、把只有 `START` 无 `END` 的在途请求标为 `UNKNOWN`，并在调用 Critic 前以 **fail-closed** 方式持久化 `criticCheckpointResumes`（每草稿每 attempt 最多计 1 次）；请求成功终态 `SUCCESS` 与调用/Token 估算用量在同一次持久写入中原子落盘。

关键并发与容错约束：

1. **锁竞争不丢消息，过期失锁零副作用**：`VideoAnalysisConsumer` 使用带等待时间的 `lock.tryLock(waitSeconds)`，争抢失败或被中断时抛出 `LockContentionException`（位于业务失败 catch 之外），既不静默 ACK，也不增加失败计数、不进 DLQ、不误删 `activeKey`。`activeKey` 归属值采用 `messageId:fence`，所有终态/死信写入均在运行头行锁下先验可写令牌（禁止对任意终态降级），失败台账写入与 `DEAD_LETTERED(dlqPending=true)` 先于 DLQ 主题外发原子落库，外发异常由有界定时恢复幂等补发，确保过期消费者即使收到永久失败也绝不写脏台账、发假死信、发 `FAILED` 或误删继任活跃键。
2. **业务修订 vs MQ 重复消费 & 追问隔离**：同 `messageId` 或已完成 `revisionId` 再次投递时，`claim()` 直接返回 `DUPLICATE_COMPLETED` / `DUPLICATE_SUPERSEDED`（ACK-only，0 模型调用）；未预留的 v2 消息与无 DB 历史证据的遗留消息一律按 `LEGACY_ORPHAN_QUARANTINED` 隔离；新业务修订生成新 `messageId` + `revisionId`，`generation + 1`，在发送 MQ 前先 DB `reserve()` 落库，状态接口立刻返回 `QUEUED / REVISION_PENDING` 隐藏旧 `COMPLETED` 结果；首次发送不确定后二次重试无论抛出何种异常均保留预留由有界定时扫描 `republishStaleRuns()` 兜底，无人值守恢复达上限后自动收敛为可观测终态 `FAILED` 并落盘台账，避免永久卡死。跨媒体共享缓存仅接受严格溯源的非修订 `START` 产出且让位于本地已有结果与本地草稿校验；`/follow-up` 走无状态 `runStateless()` 路径，绝不读写活跃分析任务的持久化 Checkpoint。
3. **Critic CAS、上下文锁与漂移拦截**：所有上下文写入与草稿/终态校验统一按 `media:context -> run:{digest}` 顺序加行锁；恢复草稿前先检查 DB 真源上下文，缺失时零重建/零 ASR 直接拒绝为 `CONTEXT_CHANGED`；`saveCriticState()` 校验 `messageId/revisionId`、预期 `round`、`draftVersion` 与上下文指纹；管理员重放严格要求当前失败头与精确非空 `failureLedgerId`/动作/修订行匹配，确定性发送拒绝时完整回滚已应用修订行、原草稿与失败头。
4. **单事务终态提交与原子版本化缓存**：`checkpointService.finish()` 在同一事务内原子提交 `result`、`stage`、`trace`、`mediaFile` 摘要、修订清理与 `run` 终态；提交后的存在性/读取/SSE 推送全部独立异常隔离，绝不触发业务失败重试；Redis 缓存回填采用原子 Lua 比较 `_generation`，防止冷缓存回填与新代际提交交错写脏。

### 1.2 隔离双 JVM 进程重启实测（`ISOLATED_RESTART_FILE_BACKED_TWO_JVM`）

测试入口：[IsolatedConsumerRestartTest.java](../server/src/test/java/com/example/server/restart/IsolatedConsumerRestartTest.java)（执行命令：`cd server && .\mvnw.cmd test "-Dtest=IsolatedConsumerRestartTest"`，或根目录运行 `.\scripts\verify-p1-restart.ps1`）。每次运行在 `server/target/p1-restart/*.json` 生成可核查时间线工件。

| 场景 | 媒体 / 模式 | 崩溃时机 | 进程退出码 | 终态 | 模型调用序列（服务端日志） | 累计模型调用 / `criticCheckpointResumes` | 关键验证结论 |
| --- | --- | --- | --- | --- | --- | ---: | --- |
| `pass` | `101` / `GENERAL` | Executor v1 落盘后 `Runtime.halt(137)` | `[137, 0]` | `COMPLETED / ANALYSIS_COMPLETED` | `PLANNER -> EXECUTOR -> CRITIC` | `3` / `1` | 进程 B 未重复执行 Planner/Executor，直接接续 Critic 通过；`draftVersion=1`，`selectedIds=[S0.A, S0.O0, S1.A]` |
| `fail-rewrite-pass` | `102` / `GENERAL` | Executor v1 落盘后 `Runtime.halt(137)` | `[137, 0]` | `COMPLETED / ANALYSIS_COMPLETED` | `PLANNER -> EXECUTOR -> CRITIC -> EXECUTOR -> CRITIC` | `5` / `1` | 进程 B 接续 Critic R1 失败后触发 R2 Executor，产生 `draftVersion=2` 并由 Critic R2 通过；R1 草稿未重复生成 |
| `kill-in-critic` | `103` / `GENERAL` | Critic R1 请求挂起时外部 `destroyForcibly()` | `[非零实际退出码, 0]` | `COMPLETED / ANALYSIS_COMPLETED` | `PLANNER -> EXECUTOR -> CRITIC -> CRITIC` | `3`（完成态统计；含 1 次在途 `UNKNOWN`） / `1` | 在途 Critic 记为 `UNKNOWN`，重启后跳过 Executor 直接重跑 Critic；E1 零重复，`dlqSendCount=0` |
| `changed-context` | `104` / `GENERAL` | Executor v1 落盘后改写同段数上下文内容 | `[137, 0]` | `CONTEXT_CHANGED` | `PLANNER -> EXECUTOR` | `2`（进程 B `0` 调用） / `0` | `ctx1:` 指纹校验零模型调用即拦截，`dlqCount=0`、`dlqSendCount=0`，`attempts[1].status=FAILED`，详情记录新旧指纹 |
| `duplicate-then-new-revision` | `105` / `GENERAL` | START 完成 -> 重复 START -> 新修订 Executor 后 `halt(137)` -> 恢复 -> 重复修订（5 个独立子 JVM） | `[0, 0, 137, 0, 0]` | `COMPLETED / ANALYSIS_COMPLETED` | `PLANNER -> EXECUTOR -> CRITIC -> EXECUTOR -> CRITIC` | 修订 run `2` / `1` | 重复 START 增调用 `0`、重复修订增调用 `0`；新修订 `generation=2` 沿用已提交计划跳过 Planner，崩溃后从 Critic 恢复且 `dlqCount=0`、`dlqSendCount=0` |

> 说明：上述 `ISOLATED_RESTART_FILE_BACKED_TWO_JVM` 套件在 Spring 容器之外直接实例化生产 `VideoAnalysisConsumer / AiService / AgentLoopService / AgentCheckpointService / DeepSeekUtils`，使用按操作加 OS 文件锁 + 原子文件替换的 `FileBackedStore` 和回环脚本化模型服务，证明真实跨进程硬崩溃后的恢复协议、草稿零重复生成、在途 `UNKNOWN` 审计、上下文漂移拦截及重复/修订隔离；该文件替身**不提供**数据库 InnoDB 行锁或多写 `@Transactional` 事务回滚语义（后两者由生产代码注解配置与 MySQL 集成环境验证）。若需在本地 Docker Compose 环境下进一步演练真 MySQL/Redis/RocketMQ 容器启停，可运行 `.\scripts\verify-p1-restart.ps1 -CheckDocker` 检查依赖状态（手动可选，不进入无容器 GitHub Actions CI）。

### 1.3 页面刷新与 SSE 重连验证（`SSE_RECONNECT`，不替代进程重启）

- **后端**（[TaskEventServiceTest.java](../server/src/test/java/com/example/server/service/TaskEventServiceTest.java)、[AnalysisStatusServiceTest.java](../server/src/test/java/com/example/server/service/AnalysisStatusServiceTest.java)）：
  - `subscribe(mediaId, goal, mode, snapshotSupplier)` 先注册带缓冲的串行订阅器，再读取 DB 真源快照，关闭「读快照后、挂监听前」的丢事件窗口；Pub/Sub 通知只作为唤醒信号，向客户端推送前重新读取 DB 真源，拒发滞后 `QUEUED` 与低 `seq` 事件；终态仅关闭一次连接。
  - 状态快照严格按优先级解析：`QUEUED / REVISION_PENDING` 隐藏旧结果；终态失败隐藏旧结果；已提交完成态压过过期 `activeKey`；`EXECUTOR_COMPLETED` 等中间态即使无 Redis `activeKey` 也返回 `PROCESSING`（消息固定为 `"Executor 草稿已保存，等待 Critic 核验"`）。
- **前端**（[taskEvents.test.js](../client/src/taskEvents.test.js)、[useAnalysisWorkspace.test.js](../client/src/useAnalysisWorkspace.test.js)）：
  - 支持末尾缺少 `\n\n` 的最后一个 SSE 帧解析；异常干净 EOF 仅触发一次 `onError`；按单调 `seq` 忽略旧消息和过期流回调；收到 `NOT_STARTED` 时结束加载态而非永久转圈；页面切换或刷新中止陈旧元信息请求并确保错误信息在非编辑态可见。

---

## 二、P1-3：同预算角色消融驱动与校准门禁

### 2.1 四组受控设计（`R0` / `R1` / `R2` / `R3`）

复用真实 `AgentLoopService.runExperiment()` 与 `DeepSeekUtils`，固定相同的初始证据下标、模式、`maxRounds=2`、`maxModelCalls=5`、`maxDurationMs=120_000`、`maxEstimatedTokens=50_000`、`temperature=0`、`maxOutputTokens=768`、`constrainedDecoding=true`：

| 组别 | 启用角色 | 允许动作 | 回答的核心问题 |
| --- | --- | --- | --- |
| `R0` | 单次直接生成（无 Planner、无 Critic、无补检） | 1 次模型调用 | 去掉多角色编排后，原始单次生成的基线表现 |
| `R1` | Planner + Executor（无 Critic、无补检） | 最多 2 次模型调用 | 仅增加任务拆解能否提升结构与目标覆盖 |
| `R2` | Planner + Executor + Critic（**仅原证据内修订**，禁止追加新片段） | 最多 2 轮、5 次模型调用 | Critic 反思与 Java 校验在不看新证据时的净收益与误改 |
| `R3` | Planner + Executor + Critic + 定向补检 | 最多 2 轮、5 次模型调用 | 放开定向证据补充后的增量收益、新增片段与额外成本 |

### 2.2 Fail-Closed 校准门禁与统计口径

由共享纯 Java 运行器 [AblationRunner.java](../server/src/main/java/com/example/server/service/AblationRunner.java) 和报告模型 [AblationReport.java](../server/src/main/java/com/example/server/service/AblationReport.java) 实现，同时被 `ExperimentCli ablation` 和 `OfflineAgentEvaluationRunner.runAblation()` 调用：

1. **先校准后评测（Fail-Closed）**：在调用 LLM Judge 评测任何任务之前，先运行 4 条固定答案校准题（2 正例、2 关键错误反例），独立于任务列表；校准要求 4/4 全匹配（含预期通过状态、精确违规项集合、2 条反例忠实度 `< 3`）。任一校准未过则 `calibration.status = CALIBRATION_FAILED`，所有原本符合评审条件的带量表任务均记为 `CaseStatus.CALIBRATION_FAILED`（无量表任务仍保持 `SKIPPED_NO_RUBRIC`），发出 **0 次任务 Judge 请求**。
2. **总分母与互斥分区**：每组 `passRate = passed / total`（永远以全量题数 `total` 为分母，不把失败/跳过题从分母剔除），并保证严格互斥：
   `total == scored + generationFailures + judgeFailures + skippedNoRubric + unscoredCalibrationFailed`（其中 `unscoredCalibrationFailed` 统计 `CaseStatus.CALIBRATION_FAILED` 样本数）。
3. **成对退化与严格单试用量统计**：逐组输出相对 `R0` 和相对上一组（`R1` 对 `R0` 去重不重复列）的 `baselinePassToScoredFailCount`（基线通过变目标未通过）、`lostCoverageCount`（基线可评分变目标失败/缺失覆盖）与 `meanScoreDelta`（逐题 `scoreDelta` 均值）。`AgentLoopService.runExperiment()` 强制开启 `DeepSeekUtils.strictNoRetryScope()`，关闭 429/5xx/IO 传输重试、二次 JSON 修复及 `repairPlan`，并施加角色调用上限（`R0 <= 1`、`R1 <= 2`、`R2/R3 <= 5`），不改变默认生产/P0 行为。真实 Provider Token 保留未知分量为 `null`（绝不把缺失输出补为 `0` 或丢弃 `total_tokens`-only），`providerTokenCoverage` 严格按同时返回输入与输出的完整回报占比计算，并统计最近秩 `p50 / p95` 耗时。
4. **安全回环客户端与冻结基线保护**：`LoopbackChatModel` 强制校验 `http://127.0.0.1` 回环地址、关闭 HTTP 重定向（`Redirect.NEVER`）、0 隐式重试，默认 CLI 为脚本化零网络模式，仅在显式传入 `--live` 时连接本机服务；`scripts/test_p1_experiment.py` 钉死 `faf4c66` 基线 P0 夹具的独立黄金 SHA-256 哈希，防止误改 P0 冻结数据。

### 2.3 脚本化离线回归结果（`UNIT_MOCK` / `SCRIPTED_ZERO_NETWORK`）

执行命令：

```powershell
python -B -m unittest discover -s scripts -p "test_p1_*.py" -v
python -B scripts/p1_experiment.py smoke
```

- `p1_experiment.py smoke` 运行 3 条合成对照任务 × 4 组 = **12 个脚本化 arm-case**、4/4 校准通过、0 外部网络调用：
  - `ab-long-withheld`（>300s 隐藏后续更正）：`R3` 检索到新增更正片段（`addedIds` 非空），`R2` 严守 `addedIds=[]`；
  - `ab-short-visible`（短片全可见对照）：`R3` 的 `addedIds=[]`；
  - `ab-no-rubric`（无量表样本）：按 `SKIPPED_NO_RUBRIC` 计入总分母互斥统计。
- Java 单元测试（`AblationRunnerTest`、`CalibrationGateTest`、`OfflineEvaluationReportTest`、`ExperimentCliTest`）验证了 4/4 校准拦截、总分母统计、回环地址与禁用重定向约束、以及 P0 冻结夹具哈希零变更。

---

## 三、暂缓项与本机真实模型 / ASR 预算预案（`LOCAL_LIVE_PENDING_APPROVAL`）

### 3.1 暂缓项决定（依升级计划门槛）

- **P1-2（「核对这句话」自动复核页面）**：暂缓。P0-2 在本机 1.5B 模型上的自然与合成复核尚未证实 E2 净纠错收益（人工与 AI 盲评均不支持采用 E2），按计划红线不提前开发产品化复核页面。
- **P1-4（模型自主选工具）**：暂缓。待固定策略（R0–R3）在真实模型消融中暴露明确局限后再做同预算评估；当前对外按「受控工作流中的复核与补检」介绍。

### 3.2 P1-3 本机真实模型消融预算预案（待确认后执行）

调用 `python -B scripts/p1_experiment.py ceilings --tasks 20` 可直接复算请求上限：

| 规划批次 | 题目数 | 组别 | 校准题 | 标称首轮最大请求数 | 硬上限请求数（5 次生成 + 1 次评审 / case） | 预计云端费用 |
| --- | ---: | --- | ---: | ---: | ---: | ---: |
| 本机预试批次（建议先行） | 6（留出子集） | R0/R1/R2/R3 | 4 | `106` | `148` | `0 元`（本机回环模型） |
| 完整 20 题离线量表批次 | 20 | R0/R1/R2/R3 | 4 | `344` | `484` | `0 元`（本机回环模型） |

- **模型选型建议**：P0 已证实 `Qwen2.5-1.5B-Instruct Q4_K_M` 在 `json_object` 和 Critic 结构输出上仍有较多截断/格式失败，且无法稳定通过 4/4 校准门禁；建议本机 `llama.cpp` 优先评估免费开源 **Qwen2.5-7B-Instruct（Q4_K_M）** 或 **Qwen3-8B / Qwen2.5-3B-Instruct**，先只跑 **4 条校准题** 确认通过 `4/4` 门禁，再决定是否推进 6 题预试和 20 题全量批次。
- **可选 ASR 升级评估（如后续需重采真实视频）**：P0 冻结批次使用 `Whisper Base` 且保持冻结不覆盖；若后续另开独立实验批次重采中英混合技术视频，建议先做 1 条短视频对照（对比 `whisper.cpp large-v3-turbo-q5_0` 与 `SenseVoiceSmall` 的中英技术词错误率与耗时），确认显著改善后再采集新批次，结果单独存放仓库外独立目录，绝不覆盖 P0 冻结数据。
