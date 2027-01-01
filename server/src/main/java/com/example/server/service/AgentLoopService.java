package com.example.server.service;

import com.example.server.dto.AgentState;
import com.example.server.dto.AnalysisMode;
import com.example.server.dto.AnalysisResult;
import com.example.server.dto.AnalysisRunRecord;
import com.example.server.dto.AnalysisRunRecord.RunToken;
import com.example.server.dto.TaskStage;
import com.example.server.dto.TaskStatus;
import com.example.server.dto.VideoContext;
import com.example.server.service.CriticRetryPolicy.Reason;
import com.example.server.service.mode.ModeProfile;
import com.example.server.utils.DeepSeekUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/** 受控 Agent 编排器：恢复状态、执行一轮分析、校验证据，再决定结束还是补跑。 */
@Service
public class AgentLoopService {

    private static final Logger log = LoggerFactory.getLogger(AgentLoopService.class);
    private static final int MAX_PLAN_TASKS = 5;

    /** P1-3 分组消融臂：生产路径不受影响，仍走完整有界闭环。 */
    public enum AblationArm {
        R0,
        R1,
        R2,
        R3
    }

    /** P1-3 离线消融统一预算上限。 */
    public record ExperimentBudget(
            int maxRounds,
            long maxDurationMs,
            long maxEstimatedTokens,
            double maxEstimatedCost,
            int maxModelCalls
    ) {
        public ExperimentBudget {
            if (maxRounds < 1 || maxDurationMs < 1 || maxEstimatedTokens < 1
                    || maxEstimatedCost < 0 || maxModelCalls < 1) {
                throw new IllegalArgumentException("消融实验预算配置无效");
            }
        }
    }

    private final DeepSeekUtils deepSeekUtils;
    private final LongVideoContextService longVideoContextService;
    private final AgentCheckpointService checkpointService;
    private final AgentTelemetry telemetry;
    private final EvidenceVerificationService evidenceVerificationService;
    private final TaskEventService taskEventService;
    private final int maxRounds;
    private final long maxDurationMs;
    private final long maxEstimatedTokens;
    private final double maxEstimatedCost;

    public AgentLoopService(DeepSeekUtils deepSeekUtils,
                            LongVideoContextService longVideoContextService,
                            AgentCheckpointService checkpointService,
                            AgentTelemetry telemetry,
                            EvidenceVerificationService evidenceVerificationService,
                            TaskEventService taskEventService,
                            @Value("${agent.budget.max-rounds:2}") int maxRounds,
                            @Value("${agent.budget.max-duration-ms:120000}") long maxDurationMs,
                            @Value("${agent.budget.max-estimated-tokens:50000}") long maxEstimatedTokens,
                            @Value("${agent.budget.max-estimated-cost:0}") double maxEstimatedCost) {
        this.deepSeekUtils = deepSeekUtils;
        this.longVideoContextService = longVideoContextService;
        this.checkpointService = checkpointService;
        this.telemetry = telemetry;
        this.evidenceVerificationService = evidenceVerificationService;
        this.taskEventService = taskEventService;
        if (maxRounds < 1 || maxDurationMs < 1 || maxEstimatedTokens < 1 || maxEstimatedCost < 0) {
            throw new IllegalArgumentException("Agent 终止预算配置无效");
        }
        this.maxRounds = maxRounds;
        this.maxDurationMs = maxDurationMs;
        this.maxEstimatedTokens = maxEstimatedTokens;
        this.maxEstimatedCost = maxEstimatedCost;
    }

    public AgentState run(VideoContext context) {
        return run((Long) null, context, null);
    }

    /** 兼容旧调用方:无模式 = GENERAL(空指令 Profile)。 */
    public AgentState run(Long mediaId, VideoContext context) {
        return run(mediaId, context, null);
    }

    /** 执行受控分析。无模式时等价于 GENERAL。 */
    public AgentState run(Long mediaId, VideoContext context, ModeProfile profile) {
        return executeControlled(null, mediaId, mediaId, context, profile);
    }

    /**
     * 无状态追问入口：仅用 retrievalMediaId 执行只读长视频证据检索，绝不读写任何分析任务的持久化
     * plan / criticState / stage / result Checkpoint，避免与同目标活跃任务互相干扰。
     */
    public AgentState runStateless(Long retrievalMediaId, VideoContext context, ModeProfile profile) {
        return executeControlled(null, null, retrievalMediaId, context, profile);
    }

    /** 带持久化运行围栏令牌的执行入口：用于 MQ 消费者与崩溃恢复。 */
    public AgentState runWithToken(RunToken token, VideoContext context, ModeProfile profile) {
        if (token == null) throw new IllegalArgumentException("RunToken is required");
        return executeControlled(token, token.mediaId(), token.mediaId(), context, profile);
    }

    /**
     * P1-3 离线消融入口：R0/R1/R2/R3 共用相同的固定初始切片、模式、预算与轮次上限。
     * 完整上下文仅对 R3 定向检索可见，R0/R1/R2 与 Planner 始终只见同一初始切片。
     * 强制开启无隐藏重试作用域，并施加角色级严格调用上限（R0<=1、R1<=2、R2/R3<=budget.maxModelCalls）。
     */
    public AgentState runExperiment(VideoContext full,
                                    ModeProfile profile,
                                    AblationArm arm,
                                    List<Integer> initialSegmentIndices,
                                    ExperimentBudget budget) {
        validateContext(full);
        if (arm == null) throw new IllegalArgumentException("AblationArm is required");
        if (budget == null) throw new IllegalArgumentException("ExperimentBudget is required");
        validateStrictIndices(initialSegmentIndices, full.segments().size(), "初始证据片段下标");

        VideoContext initialSlice = restoreContextByIndices(full, initialSegmentIndices);
        String contextVersion = full.fingerprint();
        int armCallCap = switch (arm) {
            case R0 -> Math.min(budget.maxModelCalls(), 1);
            case R1 -> Math.min(budget.maxModelCalls(), 2);
            case R2, R3 -> budget.maxModelCalls();
        };
        ExperimentBudget effectiveBudget = new ExperimentBudget(
                budget.maxRounds(),
                budget.maxDurationMs(),
                budget.maxEstimatedTokens(),
                budget.maxEstimatedCost(),
                armCallCap);
        try (AutoCloseable ignoredNoRetry = DeepSeekUtils.strictNoRetryScope();
             AgentExecutionBudget.Scope ignored = AgentExecutionBudget.open(
                     effectiveBudget.maxDurationMs(), stage -> checkExperimentUsage(stage, effectiveBudget))) {
            return runExperimentWithinBudget(
                    full, initialSlice, initialSegmentIndices, contextVersion, profile, arm, effectiveBudget);
        } catch (BudgetExceededException e) {
            throw e;
        } catch (RuntimeException e) {
            RuntimeException exhausted = AgentExecutionBudget.exhaustion(e);
            if (exhausted == null) throw e;
            if (exhausted instanceof BudgetExceededException usage) throw usage;
            telemetry.incrementCurrent("budgetTerminations", 1);
            throw new BudgetExceededException(exhausted.getMessage(), e);
        } catch (Exception e) {
            throw new IllegalStateException("关闭无重试实验作用域失败", e);
        }
    }

    private AgentState runExperimentWithinBudget(VideoContext full,
                                                 VideoContext initialSlice,
                                                 List<Integer> initialIndices,
                                                 String contextVersion,
                                                 ModeProfile profile,
                                                 AblationArm arm,
                                                 ExperimentBudget budget) {
        List<String> initialIds = EvidenceSelection.ids(full, initialSlice);
        if (arm == AblationArm.R0) {
            AgentExecutionBudget.check("R0 Executor");
            AnalysisResult result = repairTitleIfBlank(
                    deepSeekUtils.executeDirect(initialSlice, executeInstruction(profile)));
            AgentExecutionBudget.check("R0 Output");
            validateResult(result, profile);
            AgentState.Decision decision = snapshotWithCaps(
                    1, "SINGLE_SHOT", "COMPLETE", "SINGLE_SHOT",
                    List.of(), "", initialIds, List.of(), budget.maxRounds(), budget.maxEstimatedTokens(), budget.maxEstimatedCost());
            telemetry.decision(decision);
            AgentState.DraftMeta meta = new AgentState.DraftMeta(null, null, 1L, contextVersion, initialIndices);
            return new AgentState(full.userGoal(), null, result, null, 1, List.of(decision), initialIndices, meta);
        }

        AgentExecutionBudget.check("Planner");
        AgentState.AgentPlan plan = resolvePlan(null, null, initialSlice, null, profile);
        AgentExecutionBudget.check("Planner");

        if (arm == AblationArm.R1) {
            AgentExecutionBudget.check("R1 Executor");
            AnalysisResult result = repairTitleIfBlank(
                    deepSeekUtils.execute(initialSlice, plan, null, executeInstruction(profile)));
            AgentExecutionBudget.check("R1 Output");
            validateResult(result, profile);
            AgentState.Decision decision = snapshotWithCaps(
                    1, "PLAN_ONLY", "COMPLETE", "PLAN_ONLY",
                    List.of(), "", initialIds, List.of(), budget.maxRounds(), budget.maxEstimatedTokens(), budget.maxEstimatedCost());
            telemetry.decision(decision);
            AgentState.DraftMeta meta = new AgentState.DraftMeta(null, null, 1L, contextVersion, initialIndices);
            return new AgentState(full.userGoal(), plan, result, null, 1, List.of(decision), initialIndices, meta);
        }

        // R2 与 R3 共享 Planner、Executor、Critic、本地护栏与有界修订；唯一变量是 R3 允许定向补检未见片段。
        boolean allowRetrieval = arm == AblationArm.R3;
        AgentState state = new AgentState(full.userGoal(), plan, null, null, 0, List.of(), initialIndices, null);
        VideoContext selected = initialSlice;
        while (!stopped(state)) {
            if (!state.segmentIndices().isEmpty()) {
                selected = restoreContextByIndices(full, state.segmentIndices());
            }
            int round = state.round() + 1;
            try {
                AgentExecutionBudget.check("Agent Round " + round);
                state = executeDraft(null, null, full, selected, state, profile, contextVersion);
                AgentExecutionBudget.check("Executor");
                state = critiqueRound(null, null, selected, state, profile);
                AgentExecutionBudget.check("Critic");
                state = decideExperiment(full, selected, state, profile, allowRetrieval, budget);
            } catch (RuntimeException e) {
                recordFailure(round, full, selected, e);
                throw e;
            }
        }
        validateResult(state.result(), profile);
        return state;
    }

    private AgentState decideExperiment(VideoContext full,
                                        VideoContext selected,
                                        AgentState state,
                                        ModeProfile profile,
                                        boolean allowRetrieval,
                                        ExperimentBudget budget) {
        boolean valid = isResultValid(state.result(), profile);
        var issue = CriticRetryPolicy.identify(state.result(), state.critique(), valid);
        var reason = issue.reason();
        List<String> currentIds = EvidenceSelection.ids(full, selected);
        List<String> addedIds = List.of();
        VideoContext next = selected;
        AgentState.AgentPlan plan = state.plan();
        String action = reason.action;
        String stop = "";

        if (reason == Reason.PASSED) {
            stop = "PASSED";
        } else if (state.round() >= budget.maxRounds()) {
            action = "STOP";
            stop = valid ? "ROUND_LIMIT" : "INVALID_STRUCTURE";
        } else if (reason.requiresEvidence()) {
            if (allowRetrieval) {
                var seen = new HashSet<>(currentIds);
                state.decisions().forEach(d -> seen.addAll(d.selectedIds()));
                if (!seen.containsAll(EvidenceSelection.ids(full, full))) {
                    next = refresh(null, full, selected, state, reason, seen);
                    AgentExecutionBudget.check("Evidence refresh");
                    addedIds = EvidenceSelection.ids(full, next).stream().filter(id -> !seen.contains(id)).toList();
                }
            }
            if (addedIds.isEmpty()) {
                next = selected;
                // R2 永不补检，R3 无未见片段时退回与 R2 相同的单次原证据内修订/标记未知，
                // 在未变证据上若重复同一问题摘要立即停止，防止死循环。
                boolean repeatedUnchanged = state.decisions().stream().anyMatch(d ->
                        d.addedIds().isEmpty() && d.issueDigest().equals(issue.digest()));
                if (repeatedUnchanged) {
                    action = reason == Reason.CONFLICT ? "KEEP_CONFLICT" : "MARK_UNKNOWN";
                    stop = "REPEATED_ISSUE";
                } else {
                    action = "REWRITE_IN_CONTEXT";
                    telemetry.incrementCurrent("criticRewriteOnlyRetries", 1);
                }
            }
        } else if (issue.repeated(state.decisions())) {
            action = "STOP";
            stop = valid ? "REPEATED_ISSUE" : "INVALID_STRUCTURE";
        } else if (reason == Reason.MISSING_GOAL) {
            plan = revisePlanForRetry(null, null, selected, plan, state.critique(), profile);
            AgentExecutionBudget.check("Replanner");
        } else {
            telemetry.incrementCurrent("criticRewriteOnlyRetries", 1);
        }

        AgentState.Decision decision = snapshotWithCaps(
                state.round(), reason.name(), action, stop,
                issue.claimIndices(), issue.digest(), currentIds, addedIds,
                budget.maxRounds(), budget.maxEstimatedTokens(), budget.maxEstimatedCost());
        List<AgentState.Decision> history = new ArrayList<>(state.decisions());
        history.add(decision);
        telemetry.decision(decision);
        return new AgentState(state.goal(), plan, state.result(), state.critique(),
                state.round(), history, indices(full, next), state.meta());
    }

    private AgentState executeControlled(RunToken token,
                                         Long checkpointMediaId,
                                         Long retrievalMediaId,
                                         VideoContext context,
                                         ModeProfile profile) {
        validateContext(context);
        long remainingBudgetMs = maxDurationMs;
        if (token != null) {
            long spentMs = telemetry.currentCumulativeElapsedMs();
            if (spentMs >= maxDurationMs) {
                telemetry.incrementCurrent("budgetTerminations", 1);
                throw new BudgetExceededException("Agent 恢复启动已停止：累计耗时已达到上限 " + maxDurationMs + "ms");
            }
            remainingBudgetMs = maxDurationMs - spentMs;
        }
        try (AgentExecutionBudget.Scope ignored = AgentExecutionBudget.open(remainingBudgetMs, this::checkUsage)) {
            return runWithinBudget(token, checkpointMediaId, retrievalMediaId, context, profile);
        } catch (BudgetExceededException e) {
            throw e;
        } catch (RuntimeException e) {
            RuntimeException exhausted = AgentExecutionBudget.exhaustion(e);
            if (exhausted == null) throw e;
            if (exhausted instanceof BudgetExceededException usage) throw usage;
            telemetry.incrementCurrent("budgetTerminations", 1);
            throw new BudgetExceededException(exhausted.getMessage(), e);
        }
    }

    private AgentState runWithinBudget(RunToken token,
                                       Long mediaId,
                                       Long retrievalMediaId,
                                       VideoContext context,
                                       ModeProfile profile) {
        String contextVersion = context.fingerprint();
        AgentState state;
        if (token != null) {
            AgentCheckpointService.ResumeSnapshot resumeSnap = checkpointService.loadForResume(token);
            if (resumeSnap.context() == null) {
                telemetry.recordRejection(token, TaskStage.CONTEXT_CHANGED, "CONTEXT_CHANGED",
                        0, null, "expected=" + contextVersion + " actual=ABSENT");
                throw new AgentCheckpointService.ContextChangedException(contextVersion, "ABSENT");
            }
            String dbContextVersion = resumeSnap.context().fingerprint();
            if (!contextVersion.equals(dbContextVersion)) {
                telemetry.recordRejection(token, TaskStage.CONTEXT_CHANGED, "CONTEXT_CHANGED",
                        0, null, "expected=" + contextVersion + " actual=" + dbContextVersion);
                throw new AgentCheckpointService.ContextChangedException(contextVersion, dbContextVersion);
            }
            state = resumeSnap.criticState();
        } else {
            state = mediaId == null ? null
                    : checkpointService.loadCriticState(mediaId, context.userGoal(), modeOf(profile));
        }

        // 恢复路径：先严格校验上下文快照指纹、运行身份、计划合法性及原始/下一轮片段下标与证据 ID，再决定是否终结或从 Critic 接续。
        if (state != null) {
            verifySavedStateForResume(token, context, contextVersion, state);
        }

        if (state != null && state.critique() != null && (stopped(state)
                || state.round() >= maxRounds || state.critique().passed())) {
            if (isPlanValid(state.plan()) && isResultValid(state.result(), profile)) {
                if (token == null && mediaId != null) {
                    checkpointService.saveResult(mediaId, state, modeOf(profile));
                }
                telemetry.incrementCurrent("terminalCheckpointHits", 1);
                return state;
            }
            // 已明确结构修复失败时，MQ 重投也不能重新领取整套轮次。
            if (stopped(state)) throw new IllegalArgumentException("报告结构修复已终止");
            telemetry.incrementCurrent("invalidTerminalCheckpointRepairs", 1);
            state = null;
        }

        VideoContext selected = null;
        AgentState.AgentPlan plan;
        boolean resumingInFlight = state != null;
        try {
            if (resumingInFlight) {
                // 恢复在途状态时忽略独立 plan 行，直接使用已绑定在草稿/状态上的 plan；跳过检索、Planner 和回退的 PLAN_COMPLETED 事件。
                plan = state.plan();
                List<Integer> activeIndices = resolveActiveIndices(state, token);
                selected = activeIndices.isEmpty()
                        ? longVideoContextService.selectRelevant(retrievalMediaId, context)
                        : restoreContextByIndices(context, activeIndices);
                validateContext(selected);
            } else {
                selected = longVideoContextService.selectRelevant(retrievalMediaId, context);
                AgentExecutionBudget.check("Retrieval");
                validateContext(selected);
                plan = resolvePlan(token, mediaId, selected, null, profile);
                AgentExecutionBudget.check("Planner");
                publishStage(token, mediaId, context.userGoal(), modeOf(profile),
                        "Planner 已完成任务拆解", TaskStage.PLAN_COMPLETED);
                state = new AgentState(context.userGoal(), plan, null, null, 0);
            }
        } catch (RuntimeException e) {
            recordFailure(0, context, selected, e);
            throw e;
        }

        if (state.critique() != null && state.decisions().isEmpty()) {
            // 旧检查点只存审查结果，尚未计算下一步。
            state = decide(token, mediaId, retrievalMediaId, context, selected, state, profile);
        }

        while (!stopped(state)) {
            boolean resumeDraft = state.critique() == null && state.round() > 0;
            List<Integer> activeIndices = resolveActiveIndices(state, token);
            if (!activeIndices.isEmpty()) {
                selected = restoreContextByIndices(context, activeIndices);
            }
            int round = resumeDraft ? state.round() : state.round() + 1;
            try {
                AgentExecutionBudget.check("Agent Round " + round);
                if (resumeDraft) {
                    long draftVersion = state.meta() != null ? state.meta().draftVersion() : state.round();
                    List<String> selectedIds = EvidenceSelection.ids(context, selected);
                    // 在发起 Critic 模型调用之前先落盘 criticCheckpointResumes 与恢复时间线（fail-closed）。
                    telemetry.recordDraftResumed(token, round, draftVersion, contextVersion, selectedIds);
                } else {
                    state = executeDraft(token, mediaId, context, selected, state, profile, contextVersion);
                    AgentExecutionBudget.check("Executor");
                }
                state = critiqueRound(token, mediaId, selected, state, profile);
                AgentExecutionBudget.check("Critic");
                state = decide(token, mediaId, retrievalMediaId, context, selected, state, profile);
            } catch (RuntimeException e) {
                recordFailure(round, context, selected, e);
                throw e;
            }
        }
        validateResult(state.result(), profile);
        if (token == null && mediaId != null) {
            checkpointService.saveResult(mediaId, state, modeOf(profile));
        }
        return state;
    }

    private void verifySavedStateForResume(RunToken token,
                                           VideoContext full,
                                           String currentContextVersion,
                                           AgentState state) {
        AgentState.DraftMeta meta = state.meta();
        if (token != null && meta == null) {
            telemetry.recordRejection(token, TaskStage.UNVERIFIED_DRAFT, "UNVERIFIED_DRAFT",
                    state.round(), null, "missing_draft_meta");
            throw new AgentCheckpointService.UnverifiedDraftException("历史在途草稿缺少元数据，拒绝无校验恢复");
        }
        if (meta != null) {
            if (token != null && (!Objects.equals(meta.messageId(), token.messageId())
                    || !Objects.equals(meta.revisionId(), token.revisionId()))) {
                telemetry.recordRejection(token, TaskStage.UNVERIFIED_DRAFT, "UNVERIFIED_DRAFT",
                        state.round(), meta.draftVersion(), "draft_run_identity_mismatch");
                throw new AgentCheckpointService.UnverifiedDraftException("已保存草稿与当前运行身份不匹配");
            }
            if (meta.contextVersion() == null || meta.contextVersion().isBlank()) {
                telemetry.recordRejection(token, TaskStage.UNVERIFIED_DRAFT, "UNVERIFIED_DRAFT",
                        state.round(), meta.draftVersion(), "missing_context_version");
                throw new AgentCheckpointService.UnverifiedDraftException("草稿缺少上下文快照指纹");
            }
            if (!currentContextVersion.equals(meta.contextVersion())) {
                telemetry.recordRejection(token, TaskStage.CONTEXT_CHANGED, "CONTEXT_CHANGED",
                        state.round(), meta.draftVersion(),
                        "expected=" + meta.contextVersion() + " actual=" + currentContextVersion);
                throw new AgentCheckpointService.ContextChangedException(meta.contextVersion(), currentContextVersion);
            }
            if (token != null && !isPlanValid(state.plan())) {
                telemetry.recordRejection(token, TaskStage.UNVERIFIED_DRAFT, "UNVERIFIED_DRAFT",
                        state.round(), meta.draftVersion(), "invalid_saved_plan");
                throw new AgentCheckpointService.UnverifiedDraftException("已保存草稿的 Planner 计划无效");
            }
            boolean unreviewedDraft = state.critique() == null && state.round() > 0;
            if (token != null && unreviewedDraft && meta.draftIndices().isEmpty()) {
                telemetry.recordRejection(token, TaskStage.UNVERIFIED_DRAFT, "UNVERIFIED_DRAFT",
                        state.round(), meta.draftVersion(), "empty_draft_indices");
                throw new AgentCheckpointService.UnverifiedDraftException("已保存草稿缺少原始 draftIndices");
            }
            if (!meta.draftIndices().isEmpty()) {
                try {
                    validateStrictIndices(meta.draftIndices(), full.segments().size(), "原始草稿片段下标");
                } catch (IllegalArgumentException invalid) {
                    telemetry.recordRejection(token, TaskStage.UNVERIFIED_DRAFT, "UNVERIFIED_DRAFT",
                            state.round(), meta.draftVersion(), "invalid_draft_indices");
                    throw new AgentCheckpointService.UnverifiedDraftException("原始草稿片段下标非法: " + invalid.getMessage());
                }
                VideoContext restoredDraftSlice = restoreContextByIndices(full, meta.draftIndices());
                List<String> restoredIds = EvidenceSelection.ids(full, restoredDraftSlice);
                if (restoredIds.isEmpty()) {
                    telemetry.recordRejection(token, TaskStage.UNVERIFIED_DRAFT, "UNVERIFIED_DRAFT",
                            state.round(), meta.draftVersion(), "empty_restored_evidence_ids");
                    throw new AgentCheckpointService.UnverifiedDraftException("恢复切片未映射出有效证据 ID");
                }
                if (token != null && !meta.draftSelectedIds().isEmpty() && !restoredIds.equals(meta.draftSelectedIds())) {
                    telemetry.recordRejection(token, TaskStage.UNVERIFIED_DRAFT, "UNVERIFIED_DRAFT",
                            state.round(), meta.draftVersion(),
                            "draft_evidence_mismatch expected=" + meta.draftSelectedIds() + " actual=" + restoredIds);
                    throw new AgentCheckpointService.UnverifiedDraftException("恢复切片证据 ID 与已保存草稿选择不一致");
                }
                if (token != null && state.critique() != null && !state.decisions().isEmpty()) {
                    AgentState.Decision lastDecision = state.decisions().getLast();
                    if (lastDecision.round() == state.round()
                            && !lastDecision.selectedIds().isEmpty()
                            && !restoredIds.equals(lastDecision.selectedIds())) {
                        telemetry.recordRejection(token, TaskStage.UNVERIFIED_DRAFT, "UNVERIFIED_DRAFT",
                                state.round(), meta.draftVersion(), "decision_selected_ids_mismatch");
                        throw new AgentCheckpointService.UnverifiedDraftException("已保存草稿切片与同轮决策记录的证据 ID 不一致");
                    }
                }
            }
            if (!state.segmentIndices().isEmpty()) {
                try {
                    validateStrictIndices(state.segmentIndices(), full.segments().size(), "下一轮片段下标");
                } catch (IllegalArgumentException invalid) {
                    telemetry.recordRejection(token, TaskStage.UNVERIFIED_DRAFT, "UNVERIFIED_DRAFT",
                            state.round(), meta.draftVersion(), "invalid_next_indices");
                    throw new AgentCheckpointService.UnverifiedDraftException("下一轮片段下标非法: " + invalid.getMessage());
                }
            } else if (token != null && !unreviewedDraft) {
                telemetry.recordRejection(token, TaskStage.UNVERIFIED_DRAFT, "UNVERIFIED_DRAFT",
                        state.round(), meta.draftVersion(), "empty_next_indices");
                throw new AgentCheckpointService.UnverifiedDraftException("已审查检查点缺少下一轮片段下标");
            }
        }
    }

    private List<Integer> resolveActiveIndices(AgentState state, RunToken token) {
        if (state == null) return List.of();
        boolean unreviewedDraft = state.critique() == null && state.round() > 0;
        if (unreviewedDraft && state.meta() != null) {
            if (token != null) {
                return state.meta().draftIndices();
            }
            if (!state.meta().draftIndices().isEmpty()) {
                return state.meta().draftIndices();
            }
        }
        return state.segmentIndices();
    }

    private void recordFailure(int round, VideoContext full, VideoContext selected, RuntimeException e) {
        RuntimeException exhausted = AgentExecutionBudget.exhaustion(e);
        String failure = exhausted instanceof AgentExecutionBudget.DeadlineExceededException ? "DEADLINE"
                : exhausted instanceof BudgetExceededException ? "BUDGET_EXHAUSTED"
                : e instanceof AgentCheckpointService.ContextChangedException ? "CONTEXT_CHANGED"
                : e instanceof AgentCheckpointService.UnverifiedDraftException ? "UNVERIFIED_DRAFT"
                : "EXECUTION_FAILED";
        telemetry.decision(snapshot(round, "EXECUTION", "STOP", failure, List.of(), "",
                selected == null ? List.of() : EvidenceSelection.ids(full, selected), List.of()));
    }

    private boolean stopped(AgentState state) {
        return !state.decisions().isEmpty() && !state.decisions().getLast().stopReason().isEmpty();
    }

    private VideoContext restoreContextByIndices(VideoContext full, List<Integer> segmentIndices) {
        List<VideoContext.VideoSegment> selected = segmentIndices.stream().map(index -> {
            if (index == null || index < 0 || index >= full.segments().size()) {
                throw new IllegalArgumentException("检查点中的片段超出当前上下文范围");
            }
            return full.segments().get(index);
        }).toList();
        return new VideoContext(full.source(), full.userGoal(), selected);
    }

    private void validateStrictIndices(List<Integer> segmentIndices, int segmentCount, String label) {
        if (segmentIndices == null || segmentIndices.isEmpty()) {
            throw new IllegalArgumentException(label + "不能为空");
        }
        int prev = -1;
        for (Integer index : segmentIndices) {
            if (index == null || index < 0 || index >= segmentCount) {
                throw new IllegalArgumentException(label + "越界: " + index);
            }
            if (index <= prev) {
                throw new IllegalArgumentException(label + "必须唯一且严格升序");
            }
            prev = index;
        }
    }

    private List<Integer> indices(VideoContext full, VideoContext selected) {
        return selected.segments().stream().map(full.segments()::indexOf).toList();
    }

    private AgentState.AgentPlan resolvePlan(RunToken token,
                                             Long mediaId,
                                             VideoContext context,
                                             AgentState savedState,
                                             ModeProfile profile) {
        AgentState.AgentPlan plan = token != null
                ? checkpointService.loadPlanDb(mediaId, context.userGoal(), modeOf(profile))
                : (mediaId == null ? null : checkpointService.loadPlan(mediaId, context.userGoal(), modeOf(profile)));
        if (plan == null && savedState != null) plan = savedState.plan();
        boolean shouldPersist = false;
        if (plan == null) {
            plan = deepSeekUtils.plan(context, planInstruction(profile));
            shouldPersist = true;
        }
        if (!isPlanValid(plan) && !DeepSeekUtils.isStrictNoRetry()) {
            plan = deepSeekUtils.repairPlan(context, plan, planInstruction(profile));
            telemetry.incrementCurrent("planStructureRepairs", 1);
            shouldPersist = true;
        }
        validatePlan(plan);
        if (shouldPersist) {
            if (token != null) {
                checkpointService.savePlanFenced(token, plan);
            } else if (mediaId != null) {
                checkpointService.savePlan(mediaId, context.userGoal(), modeOf(profile), plan);
            }
        }
        return plan;
    }

    private AgentState executeDraft(RunToken token,
                                    Long mediaId,
                                    VideoContext full,
                                    VideoContext selected,
                                    AgentState previous,
                                    ModeProfile profile,
                                    String contextVersion) {
        publishStage(token, mediaId, full.userGoal(), modeOf(profile),
                "Executor 正在按计划生成结构化产物", TaskStage.EXECUTOR_STARTED);
        AnalysisResult result = previous.critique() == null
                ? deepSeekUtils.execute(selected, previous.plan(), null, executeInstruction(profile))
                : deepSeekUtils.execute(selected, previous.plan(), previous.critique(),
                        executeInstruction(profile), previous.result());
        if (!previous.decisions().isEmpty() && previous.decisions().getLast().action().equals("PATCH_GOAL")) {
            result = CriticRetryPolicy.patchGoal(previous.result(), result);
        }
        result = repairTitleIfBlank(result);
        long nextDraftVersion = previous.meta() == null ? 1L : previous.meta().draftVersion() + 1L;
        List<Integer> draftIndices = indices(full, selected);
        List<String> draftSelectedIds = EvidenceSelection.ids(full, selected);
        AgentState.DraftMeta meta = new AgentState.DraftMeta(
                token == null ? null : token.messageId(),
                token == null ? null : token.revisionId(),
                nextDraftVersion,
                contextVersion,
                draftIndices,
                draftSelectedIds);
        AgentState draft = new AgentState(full.userGoal(), previous.plan(), result, null,
                previous.round() + 1, previous.decisions(), draftIndices, meta);
        telemetry.updateDraftMeta(nextDraftVersion, contextVersion);
        if (token != null) {
            AnalysisRunRecord saved = checkpointService.saveExecutionState(token, draft, telemetry.snapshotCurrent());
            publishStageWithSeq(token, full.userGoal(), modeOf(profile),
                    "Executor 草稿已保存，等待 Critic 核验", TaskStage.EXECUTOR_COMPLETED, saved.seq());
        } else if (mediaId != null) {
            checkpointService.saveExecutionState(mediaId, draft, modeOf(profile));
            publishStage(null, mediaId, full.userGoal(), modeOf(profile),
                    "Executor 草稿已保存，等待 Critic 核验", TaskStage.EXECUTOR_COMPLETED);
        }
        return draft;
    }

    private AnalysisResult repairTitleIfBlank(AnalysisResult result) {
        if (result != null && result.title().isBlank()) {
            telemetry.incrementCurrent("localTitleRepairs", 1);
            return new AnalysisResult("视频分析报告", result.conclusions(), result.evidence(),
                    result.suggestions(), result.sections());
        }
        return result;
    }

    private AgentState critiqueRound(RunToken token, Long mediaId, VideoContext context, AgentState draft, ModeProfile profile) {
        publishStage(token, mediaId, context.userGoal(), modeOf(profile),
                "Critic 正在核验目标覆盖与时间戳证据", TaskStage.CRITIC_STARTED);
        AnalysisResult result = draft.result();
        AgentState.CriticResult critique;
        if (!isResultValid(result, profile)) {
            // 缺少必要字段时，先由本地检查指出缺口，避免让模型审查残缺的草稿。
            critique = enforceStructureBounds(result,
                    new AgentState.CriticResult(false, null, null, null, null, "STRUCTURE"), profile);
            telemetry.incrementCurrent("localStructureRejections", 1);
        } else {
            critique = enforceEvidenceBounds(context, result,
                    deepSeekUtils.critique(context, draft.plan(), result, criticInstruction(profile)));
            telemetry.incrementCurrent("criticRounds", 1);
            if (critique.passed()) telemetry.incrementCurrent("criticPassed", 1);
        }
        return new AgentState(context.userGoal(), draft.plan(), result, critique, draft.round(),
                draft.decisions(), draft.segmentIndices(), draft.meta());
    }

    private void validateContext(VideoContext context) {
        if (context == null || context.userGoal() == null || context.userGoal().isBlank()
                || context.segments() == null || context.segments().isEmpty()
                || context.segments().stream().anyMatch(Objects::isNull)) {
            throw new IllegalArgumentException("Agent 需要目标和至少一个视频片段");
        }
    }

    private void validatePlan(AgentState.AgentPlan plan) {
        if (!isPlanValid(plan)) {
            throw new IllegalStateException("Planner 返回了无效任务列表");
        }
    }

    private boolean isPlanValid(AgentState.AgentPlan plan) {
        return plan != null && plan.understoodGoal() != null && !plan.understoodGoal().isBlank()
                && plan.tasks() != null && !plan.tasks().isEmpty()
                && plan.tasks().size() <= MAX_PLAN_TASKS
                && plan.tasks().stream().noneMatch(
                task -> task == null || task.isBlank() || task.length() > 500);
    }

    private void validateResult(AnalysisResult result, ModeProfile profile) {
        if (!isResultValid(result, profile)) {
            throw new IllegalArgumentException("Executor 未生成完整结构化结果，结构修复已停止");
        }
    }

    private boolean isResultValid(AnalysisResult result, ModeProfile profile) {
        boolean commonFieldsValid = result != null
                && result.title() != null && !result.title().isBlank()
                && !result.conclusions().isEmpty() && result.conclusions().stream().noneMatch(String::isBlank)
                && result.evidence() != null && !result.evidence().isEmpty();
        if (!commonFieldsValid || profile == null || profile.requiredSectionKeys().isEmpty()) {
            return commonFieldsValid;
        }
        return missingSectionKeys(result, profile).isEmpty();
    }

    private AgentState.CriticResult enforceEvidenceBounds(VideoContext context,
                                                           AnalysisResult result,
                                                           AgentState.CriticResult critique) {
        if (critique == null) {
            critique = new AgentState.CriticResult(false, List.of("Critic 未返回有效结果"), null, null, null);
        }
        boolean hasDeclaredProblems = !critique.feedback().isEmpty()
                || !critique.missingRequirements().isEmpty()
                || !critique.unsupportedClaims().isEmpty()
                || !critique.requiredTimestamps().isEmpty()
                || (!critique.issueType().isEmpty() && !"NONE".equals(critique.issueType()));
        if (critique.passed() && hasDeclaredProblems) {
            critique = new AgentState.CriticResult(
                    false,
                    critique.feedback(),
                    critique.missingRequirements(),
                    critique.unsupportedClaims(),
                    critique.requiredTimestamps(), critique.issueType());
        }
        if (!critique.passed()
                && critique.feedback().isEmpty()
                && critique.missingRequirements().isEmpty()
                && critique.unsupportedClaims().isEmpty()
                && critique.requiredTimestamps().isEmpty()) {
            critique = new AgentState.CriticResult(
                    false,
                    List.of("重新检查目标覆盖、结构完整性和证据绑定"),
                    List.of(), List.of(), List.of(), critique.issueType());
        }
        List<AnalysisResult.Evidence> invalidEvidence = result.evidence().stream()
                .filter(evidence -> !evidenceVerificationService.supported(context, evidence))
                .toList();
        List<String> unsupportedClaims = result.conclusions().stream()
                .filter(claim -> result.evidence().stream().noneMatch(
                        evidence -> evidenceVerificationService.supportsClaim(context, claim, evidence)))
                .toList();
        if (invalidEvidence.isEmpty() && unsupportedClaims.isEmpty()) return critique;

        List<String> unsupported = new ArrayList<>(critique.unsupportedClaims());
        unsupportedClaims.stream()
                .filter(claim -> !unsupported.contains(claim))
                .forEach(unsupported::add);
        invalidEvidence.stream().map(AnalysisResult.Evidence::claim)
                .filter(claim -> !claim.isBlank() && !unsupported.contains(claim)).forEach(unsupported::add);
        invalidEvidence.stream()
                .map(evidence -> "证据无法在原始 ASR/OCR 中核验: " + evidence.timestampMs())
                .forEach(unsupported::add);
        List<String> feedback = new ArrayList<>(critique.feedback());
        feedback.add("为每条结论重新检索并绑定可核验的时间戳证据");
        List<Long> requiredTimestamps = new ArrayList<>(critique.requiredTimestamps());
        invalidEvidence.stream()
                .map(AnalysisResult.Evidence::timestampMs)
                .filter(timestamp -> !requiredTimestamps.contains(timestamp))
                .forEach(requiredTimestamps::add);
        return new AgentState.CriticResult(
                false,
                feedback,
                critique.missingRequirements(),
                unsupported,
                requiredTimestamps, invalidEvidence.isEmpty() ? critique.issueType() : "CITATION");
    }

    private AgentState.CriticResult enforceStructureBounds(AnalysisResult result,
                                                            AgentState.CriticResult critique,
                                                            ModeProfile profile) {
        List<String> feedback = new ArrayList<>(critique.feedback());
        if (result == null || result.title() == null || result.title().isBlank()) {
            feedback.add("补充明确的产物标题");
        }
        if (result == null || result.conclusions().isEmpty() || result.conclusions().stream().anyMatch(String::isBlank)) {
            feedback.add("补充覆盖 Planner 任务的核心结论");
        }
        if (result == null || result.evidence() == null || result.evidence().isEmpty()) {
            feedback.add("为核心结论补充带时间戳的 ASR 或 OCR 证据");
        }
        List<String> missingSections = missingSectionKeys(result, profile);
        if (!missingSections.isEmpty()) {
            feedback.add("补充当前分析模式要求的结构化段落: " + String.join(", ", missingSections));
        }
        if (feedback.equals(critique.feedback())) return critique;
        return new AgentState.CriticResult(
                false,
                feedback,
                critique.missingRequirements(),
                critique.unsupportedClaims(),
                critique.requiredTimestamps(), critique.issueType());
    }

    private AgentState decide(RunToken token,
                              Long mediaId,
                              Long retrievalMediaId,
                              VideoContext full,
                              VideoContext selected,
                              AgentState state,
                              ModeProfile profile) {
        boolean valid = isResultValid(state.result(), profile);
        var issue = CriticRetryPolicy.identify(state.result(), state.critique(), valid);
        var reason = issue.reason();
        List<String> currentIds = EvidenceSelection.ids(full, selected);
        List<String> addedIds = List.of();
        VideoContext next = selected;
        AgentState.AgentPlan plan = state.plan();
        String action = reason.action;
        String stop = "";
        if (reason == Reason.PASSED) {
            stop = "PASSED";
        } else if (state.round() >= maxRounds) {
            action = "STOP";
            stop = valid ? "ROUND_LIMIT" : "INVALID_STRUCTURE";
        } else if (reason.requiresEvidence()) {
            var seen = new HashSet<>(currentIds);
            state.decisions().forEach(d -> seen.addAll(d.selectedIds()));
            if (!seen.containsAll(EvidenceSelection.ids(full, full))) {
                next = refresh(retrievalMediaId, full, selected, state, reason, seen);
                AgentExecutionBudget.check("Evidence refresh");
                addedIds = EvidenceSelection.ids(full, next).stream().filter(id -> !seen.contains(id)).toList();
            }
            if (addedIds.isEmpty()) {
                next = selected;
                stop = "NO_NEW_EVIDENCE";
                action = reason == Reason.CONFLICT ? "KEEP_CONFLICT" : "MARK_UNKNOWN";
            } else {
                publishStage(token, mediaId, full.userGoal(), modeOf(profile),
                        "已按 Critic 反馈补充定向证据", TaskStage.EVIDENCE_REFRESHED);
            }
        } else if (issue.repeated(state.decisions())) {
            action = "STOP";
            stop = valid ? "REPEATED_ISSUE" : "INVALID_STRUCTURE";
        } else if (reason == Reason.MISSING_GOAL) {
            plan = revisePlanForRetry(token, mediaId, selected, plan, state.critique(), profile);
            AgentExecutionBudget.check("Replanner");
        } else {
            telemetry.incrementCurrent("criticRewriteOnlyRetries", 1);
        }

        AgentState.Decision decision = snapshot(state.round(), reason.name(), action, stop,
                issue.claimIndices(), issue.digest(), currentIds, addedIds);
        List<AgentState.Decision> history = new ArrayList<>(state.decisions());
        history.add(decision);
        telemetry.decision(decision);
        // 保留 state.meta() 中的本轮 draftIndices 与 draftVersion；segmentIndices 更新为下一轮 Executor 的选段。
        AgentState updated = new AgentState(state.goal(), plan, state.result(), state.critique(),
                state.round(), history, indices(full, next), state.meta());
        if (token != null) {
            long expectedVersion = state.meta() != null ? state.meta().draftVersion() : state.round();
            AnalysisRunRecord saved = checkpointService.saveCriticState(
                    token, expectedVersion, updated, telemetry.snapshotCurrent());
            publishDecisionStage(token, state, stop, valid, profile, saved.seq());
        } else if (mediaId != null) {
            checkpointService.saveCriticState(mediaId, updated, modeOf(profile));
            publishDecisionStage(null, mediaId, state, stop, valid, profile, null);
        }
        return updated;
    }

    private void publishDecisionStage(RunToken token,
                                      AgentState state,
                                      String stop,
                                      boolean valid,
                                      ModeProfile profile,
                                      Long seq) {
        publishDecisionStage(token, token.mediaId(), state, stop, valid, profile, seq);
    }

    private void publishDecisionStage(RunToken token,
                                      Long mediaId,
                                      AgentState state,
                                      String stop,
                                      boolean valid,
                                      ModeProfile profile,
                                      Long seq) {
        if (state.critique().passed()) {
            publishStageWithSeq(token, mediaId, state.goal(), modeOf(profile),
                    "Critic 校验通过，正在整理结构化结果", TaskStage.CRITIC_PASSED, seq);
        } else if (stop.isEmpty()) {
            publishStageWithSeq(token, mediaId, state.goal(), modeOf(profile),
                    "Critic 未通过，正在定向修订", TaskStage.CRITIC_RETRY_REQUIRED, seq);
        } else if (valid) {
            publishStageWithSeq(token, mediaId, state.goal(), modeOf(profile),
                    "已停止修订，正在保留核验提示", TaskStage.ANALYSIS_COMPLETED_WITH_WARNINGS, seq);
        }
    }

    private AgentState.Decision snapshot(int round, String reason, String action, String stop,
                                         List<Integer> claims, String digest,
                                         List<String> selectedIds, List<String> addedIds) {
        return snapshotWithCaps(round, reason, action, stop, claims, digest, selectedIds, addedIds,
                maxRounds, maxEstimatedTokens, maxEstimatedCost);
    }

    private AgentState.Decision snapshotWithCaps(int round, String reason, String action, String stop,
                                                 List<Integer> claims, String digest,
                                                 List<String> selectedIds, List<String> addedIds,
                                                 int roundCap, long tokenCap, double costCap) {
        var usage = telemetry.currentUsage();
        long remainingMs;
        try {
            remainingMs = AgentExecutionBudget.remainingMillis();
        } catch (AgentExecutionBudget.DeadlineExceededException e) {
            remainingMs = 0;
        }
        return new AgentState.Decision(round, reason, action, stop, claims, digest, selectedIds, addedIds,
                Math.max(0, roundCap - round), remainingMs, Math.max(0, tokenCap - usage.estimatedTokens()),
                costCap > 0 ? Math.max(0, costCap - usage.estimatedCost()) : null,
                telemetry.currentModelUsage().calls());
    }

    private VideoContext refresh(Long mediaId, VideoContext full, VideoContext selected,
                                 AgentState state, Reason reason, Set<String> seen) {
        telemetry.incrementCurrent("criticEvidenceRefreshes", 1);
        var critique = state.critique();
        // 先保留问题结论的已有依据，再按明确时间戳定位。后续澄清只取未读末段。
        var claims = critique.unsupportedClaims().stream().map(EvidenceVerificationService::normalize).toList();
        var anchors = selected.segments().stream().filter(segment -> state.result().evidence().stream()
                .anyMatch(e -> (claims.isEmpty() || claims.contains(EvidenceVerificationService.normalize(e.claim())))
                        && segment.startMs() <= e.timestampMs() && e.timestampMs() < segment.endMs())).toList();
        var candidates = new LinkedHashSet<>(anchors);
        full.segments().stream().filter(segment -> critique.requiredTimestamps().stream()
                .anyMatch(t -> t >= segment.startMs() && t < segment.endMs())).forEach(candidates::add);
        if (reason == Reason.CONFLICT || reason == Reason.CORRECTION) {
            long boundary = (anchors.isEmpty() ? selected.segments() : anchors).stream()
                    .mapToLong(VideoContext.VideoSegment::endMs).min().orElse(0);
            var read = EvidenceSelection.timeline(full).stream()
                    .filter(row -> row.entries().stream().allMatch(entry -> seen.contains(entry.id())))
                    .map(EvidenceSelection.Row::segment).toList();
            var prior = new VideoContext(full.source(), full.userGoal(), read);
            for (var segment : EvidenceSelection.extras(full, prior, false)) {
                if (segment.startMs() >= boundary) candidates.add(segment);
            }
        } else if (selected.segments().containsAll(candidates)) {
            var refined = longVideoContextService.refineForCritique(mediaId, full, selected, critique);
            candidates.addAll(refined.segments());
        }
        candidates.addAll(selected.segments());
        return longVideoContextService.withinBudget(full, new ArrayList<>(candidates));
    }

    private AgentState.AgentPlan revisePlanForRetry(RunToken token,
                                                    Long mediaId,
                                                    VideoContext context,
                                                    AgentState.AgentPlan currentPlan,
                                                    AgentState.CriticResult critique,
                                                    ModeProfile profile) {
        // 满额时 Executor 仍按 Critic 的遗漏做增量，合并后仍跑结构、引文和完整 Critic 检查。
        if (critique == null || critique.missingRequirements().isEmpty()
                || currentPlan.tasks().size() >= MAX_PLAN_TASKS) return currentPlan;

        try {
            AgentState.AgentPlan revisedPlan = deepSeekUtils.replan(
                    context, currentPlan, critique, planInstruction(profile));
            validatePlan(revisedPlan);
            // Planner 可能整份替换原计划。纯遗漏场景只接收增量，原任务和目标不变。
            var tasks = new LinkedHashSet<>(currentPlan.tasks());
            tasks.addAll(revisedPlan.tasks());
            revisedPlan = new AgentState.AgentPlan(currentPlan.understoodGoal(),
                    tasks.stream().limit(MAX_PLAN_TASKS).toList());
            telemetry.incrementCurrent("planRevisions", 1);
            if (token != null) {
                AnalysisRunRecord saved = checkpointService.savePlanFenced(token, revisedPlan);
                publishStageWithSeq(token, context.userGoal(), modeOf(profile),
                        "Planner 根据 Critic 反馈补充了遗漏任务", TaskStage.PLAN_COMPLETED, saved.seq());
            } else if (mediaId != null) {
                checkpointService.savePlan(mediaId, context.userGoal(), modeOf(profile), revisedPlan);
                taskEventService.publishAnalysis(mediaId, context.userGoal(), modeOf(profile),
                        TaskStatus.of(TaskStatus.State.PROCESSING, "Planner 根据 Critic 反馈补充了遗漏任务"),
                        TaskStage.PLAN_COMPLETED);
            }
            return revisedPlan;
        } catch (RuntimeException e) {
            AgentExecutionBudget.rethrowIfExhausted(e);
            telemetry.incrementCurrent("planRevisionFallbacks", 1);
            log.warn("agent_replan_failed mediaId={} reason={}", mediaId, e.getClass().getSimpleName());
            return currentPlan;
        }
    }

    private void publishStage(RunToken token,
                              Long mediaId,
                              String goal,
                              AnalysisMode mode,
                              String message,
                              TaskStage stage) {
        publishStageWithSeq(token, mediaId, goal, mode, message, stage, null);
    }

    private void publishStageWithSeq(RunToken token,
                                     String goal,
                                     AnalysisMode mode,
                                     String message,
                                     TaskStage stage,
                                     Long seq) {
        publishStageWithSeq(token, token.mediaId(), goal, mode, message, stage, seq);
    }

    private void publishStageWithSeq(RunToken token,
                                     Long mediaId,
                                     String goal,
                                     AnalysisMode mode,
                                     String message,
                                     TaskStage stage,
                                     Long seq) {
        if (mediaId == null) return;
        TaskStatus status = TaskStatus.of(TaskStatus.State.PROCESSING, message);
        if (token != null) {
            status = status.withMeta(stage, token.messageId(), token.revisionId(), seq);
        }
        taskEventService.publishAnalysis(mediaId, goal, mode, status, stage);
    }

    private List<String> missingSectionKeys(AnalysisResult result, ModeProfile profile) {
        if (profile == null || profile.requiredSectionKeys().isEmpty()) return List.of();
        List<String> presentKeys = result == null || result.sections() == null
                ? List.of()
                : result.sections().stream()
                        .filter(section -> section != null
                                && section.key() != null
                                && !section.key().isBlank()
                                && section.items().stream().anyMatch(item -> !item.isBlank()))
                        .map(section -> section.key().trim())
                        .distinct()
                        .toList();
        return profile.requiredSectionKeys().stream()
                .filter(required -> !presentKeys.contains(required))
                .toList();
    }

    private void checkUsage(String stage) {
        AgentTelemetry.BudgetUsage usage = telemetry.currentUsage();
        String reason = null;
        if (usage.estimatedTokens() >= maxEstimatedTokens) {
            reason = "Agent 达到最大 Token 预算 " + maxEstimatedTokens;
        } else if (maxEstimatedCost > 0 && usage.estimatedCost() >= maxEstimatedCost) {
            reason = "Agent 达到最大成本预算 " + maxEstimatedCost;
        }
        if (reason == null) return;
        telemetry.incrementCurrent("budgetTerminations", 1);
        throw new BudgetExceededException(stage + " 已停止：" + reason);
    }

    private static final Set<String> MODEL_CALL_STAGES = Set.of(
            "PLANNER", "PLANNER_REPAIR", "REPLANNER", "EXECUTOR",
            "CRITIC", "RETRIEVAL_PLANNER", "CHUNK_SUMMARY", "MODE_ROUTER");

    private void checkExperimentUsage(String stage, ExperimentBudget budget) {
        AgentTelemetry.BudgetUsage usage = telemetry.currentUsage();
        long calls = telemetry.currentModelUsage().calls();
        boolean beforeModelCall = stage != null && MODEL_CALL_STAGES.contains(stage);
        String reason = null;
        if ((beforeModelCall && calls >= budget.maxModelCalls()) || calls > budget.maxModelCalls()) {
            reason = "消融实验达到最大模型调用次数上限 " + budget.maxModelCalls();
        } else if (usage.estimatedTokens() >= budget.maxEstimatedTokens()) {
            reason = "消融实验达到最大 Token 预算 " + budget.maxEstimatedTokens();
        } else if (budget.maxEstimatedCost() > 0 && usage.estimatedCost() >= budget.maxEstimatedCost()) {
            reason = "消融实验达到最大成本预算 " + budget.maxEstimatedCost();
        }
        if (reason == null) return;
        telemetry.incrementCurrent("budgetTerminations", 1);
        throw new BudgetExceededException(stage + " 已停止：" + reason);
    }

    public static class BudgetExceededException extends IllegalStateException {
        public BudgetExceededException(String message) {
            super(message);
        }

        public BudgetExceededException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    // profile 为空(GENERAL)时返回空指令/GENERAL 模式,使 prompt 与 checkpoint 键都与引入模式前一致。
    private static AnalysisMode modeOf(ModeProfile profile) {
        return profile == null ? AnalysisMode.GENERAL : profile.mode();
    }

    private static String planInstruction(ModeProfile profile) {
        return profile == null ? "" : profile.planInstruction();
    }

    private static String executeInstruction(ModeProfile profile) {
        return profile == null ? "" : profile.executeInstruction();
    }

    private static String criticInstruction(ModeProfile profile) {
        return profile == null ? "" : profile.criticInstruction();
    }
}
