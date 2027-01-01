package com.example.server.service;

import com.example.server.dto.AgentState;
import com.example.server.dto.AnalysisMode;
import com.example.server.dto.AnalysisResult;
import com.example.server.dto.TaskStatus;
import com.example.server.dto.TaskStage;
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
import java.util.Set;

/** 受控 Agent 编排器：恢复状态、执行一轮分析、校验证据，再决定结束还是补跑。 */
@Service
public class AgentLoopService {

    private static final Logger log = LoggerFactory.getLogger(AgentLoopService.class);
    private static final int MAX_PLAN_TASKS = 5;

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
        return run(null, context, null);
    }

    /** 兼容旧调用方:无模式 = GENERAL(空指令 Profile)。 */
    public AgentState run(Long mediaId, VideoContext context) {
        return run(mediaId, context, null);
    }

    /** 执行受控分析。无模式时等价于 GENERAL。 */
    public AgentState run(Long mediaId, VideoContext context, ModeProfile profile) {
        validateContext(context);
        try (AgentExecutionBudget.Scope ignored = AgentExecutionBudget.open(maxDurationMs, this::checkUsage)) {
            return runWithinBudget(mediaId, context, profile);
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

    private AgentState runWithinBudget(Long mediaId, VideoContext context, ModeProfile profile) {
        AgentState state = mediaId == null ? null
                : checkpointService.loadCriticState(mediaId, context.userGoal(), modeOf(profile));
        if (state != null && state.critique() != null && (stopped(state)
                || state.round() >= maxRounds || state.critique().passed())) {
            if (isPlanValid(state.plan()) && isResultValid(state.result(), profile)) {
                checkpointService.saveResult(mediaId, state, modeOf(profile));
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
        try {
            selected = state == null || state.segmentIndices().isEmpty()
                    ? longVideoContextService.selectRelevant(mediaId, context)
                    : restoreContext(context, state);
            AgentExecutionBudget.check("Retrieval");
            validateContext(selected);
            plan = resolvePlan(mediaId, selected, state, profile);
            AgentExecutionBudget.check("Planner");
        } catch (RuntimeException e) {
            recordFailure(0, context, selected, e);
            throw e;
        }
        publishStage(mediaId, context.userGoal(), modeOf(profile),
                "Planner 已完成任务拆解", TaskStage.PLAN_COMPLETED);
        if (state == null) {
            state = new AgentState(context.userGoal(), plan, null, null, 0);
        } else if (!plan.equals(state.plan())) {
            state = new AgentState(state.goal(), plan, state.result(), state.critique(), state.round(),
                    state.decisions(), state.segmentIndices());
        }
        if (state.critique() != null && state.decisions().isEmpty()) {
            // 旧检查点只存审查结果，尚未计算下一步。
            state = decide(mediaId, context, selected, state, profile);
        }

        while (!stopped(state)) {
            if (!state.segmentIndices().isEmpty()) selected = restoreContext(context, state);
            boolean resumeDraft = state.critique() == null && state.round() > 0;
            int round = resumeDraft ? state.round() : state.round() + 1;
            try {
                AgentExecutionBudget.check("Agent Round " + round);
                if (resumeDraft) {
                    telemetry.incrementCurrent("criticCheckpointResumes", 1);
                } else {
                    state = executeDraft(mediaId, context, selected, state, profile);
                    AgentExecutionBudget.check("Executor");
                }
                state = critiqueRound(mediaId, selected, state, profile);
                AgentExecutionBudget.check("Critic");
                state = decide(mediaId, context, selected, state, profile);
            } catch (RuntimeException e) {
                recordFailure(round, context, selected, e);
                throw e;
            }
        }
        validateResult(state.result(), profile);
        if (mediaId != null) checkpointService.saveResult(mediaId, state, modeOf(profile));
        return state;
    }

    private void recordFailure(int round, VideoContext full, VideoContext selected, RuntimeException e) {
        RuntimeException exhausted = AgentExecutionBudget.exhaustion(e);
        String failure = exhausted instanceof AgentExecutionBudget.DeadlineExceededException ? "DEADLINE"
                : exhausted instanceof BudgetExceededException ? "BUDGET_EXHAUSTED" : "EXECUTION_FAILED";
        telemetry.decision(snapshot(round, "EXECUTION", "STOP", failure, List.of(), "",
                selected == null ? List.of() : EvidenceSelection.ids(full, selected), List.of()));
    }

    private boolean stopped(AgentState state) {
        return !state.decisions().isEmpty() && !state.decisions().getLast().stopReason().isEmpty();
    }

    private VideoContext restoreContext(VideoContext full, AgentState state) {
        List<VideoContext.VideoSegment> selected = state.segmentIndices().stream().map(index -> {
            if (index < 0 || index >= full.segments().size()) {
                throw new IllegalArgumentException("检查点中的片段超出当前上下文范围");
            }
            return full.segments().get(index);
        }).toList();
        return new VideoContext(full.source(), full.userGoal(), selected);
    }

    private List<Integer> indices(VideoContext full, VideoContext selected) {
        return selected.segments().stream().map(full.segments()::indexOf).toList();
    }

    private AgentState.AgentPlan resolvePlan(Long mediaId,
                                             VideoContext context,
                                             AgentState savedState,
                                             ModeProfile profile) {
        AgentState.AgentPlan plan = mediaId == null
                ? null
                : checkpointService.loadPlan(mediaId, context.userGoal(), modeOf(profile));
        if (plan == null && savedState != null) plan = savedState.plan();
        boolean shouldPersist = false;
        if (plan == null) {
            plan = deepSeekUtils.plan(context, planInstruction(profile));
            shouldPersist = true;
        }
        if (!isPlanValid(plan)) {
            plan = deepSeekUtils.repairPlan(context, plan, planInstruction(profile));
            telemetry.incrementCurrent("planStructureRepairs", 1);
            shouldPersist = true;
        }
        validatePlan(plan);
        if (mediaId != null && shouldPersist) {
            checkpointService.savePlan(mediaId, context.userGoal(), modeOf(profile), plan);
        }
        return plan;
    }

    private AgentState executeDraft(Long mediaId, VideoContext full, VideoContext selected,
                                    AgentState previous, ModeProfile profile) {
        publishStage(mediaId, full.userGoal(), modeOf(profile),
                "Executor 正在按计划生成结构化产物", TaskStage.EXECUTOR_STARTED);
        AnalysisResult result = previous.critique() == null
                ? deepSeekUtils.execute(selected, previous.plan(), null, executeInstruction(profile))
                : deepSeekUtils.execute(selected, previous.plan(), previous.critique(),
                        executeInstruction(profile), previous.result());
        if (!previous.decisions().isEmpty() && previous.decisions().getLast().action().equals("PATCH_GOAL")) {
            result = CriticRetryPolicy.patchGoal(previous.result(), result);
        }
        if (result != null && result.title().isBlank()) {
            result = new AnalysisResult("视频分析报告", result.conclusions(), result.evidence(),
                    result.suggestions(), result.sections());
            telemetry.incrementCurrent("localTitleRepairs", 1);
        }
        AgentState draft = new AgentState(full.userGoal(), previous.plan(), result, null,
                previous.round() + 1, previous.decisions(), indices(full, selected));
        if (mediaId != null) {
            checkpointService.saveExecutionState(mediaId, draft, modeOf(profile));
            publishStage(mediaId, full.userGoal(), modeOf(profile),
                    "Executor 草稿已保存，开始校验证据", TaskStage.EXECUTOR_COMPLETED);
        }
        return draft;
    }

    private AgentState critiqueRound(Long mediaId, VideoContext context, AgentState draft, ModeProfile profile) {
        publishStage(mediaId, context.userGoal(), modeOf(profile),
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
                draft.decisions(), draft.segmentIndices());
    }

    private void validateContext(VideoContext context) {
        if (context == null || context.userGoal() == null || context.userGoal().isBlank()
                || context.segments() == null || context.segments().isEmpty()
                || context.segments().stream().anyMatch(java.util.Objects::isNull)) {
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

    private AgentState decide(Long mediaId, VideoContext full, VideoContext selected,
                              AgentState state, ModeProfile profile) {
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
                next = refresh(mediaId, full, selected, state, reason, seen);
                AgentExecutionBudget.check("Evidence refresh");
                addedIds = EvidenceSelection.ids(full, next).stream().filter(id -> !seen.contains(id)).toList();
            }
            if (addedIds.isEmpty()) {
                next = selected;
                stop = "NO_NEW_EVIDENCE";
                action = reason == Reason.CONFLICT ? "KEEP_CONFLICT" : "MARK_UNKNOWN";
            } else {
                publishStage(mediaId, full.userGoal(), modeOf(profile),
                        "已按 Critic 反馈补充定向证据", TaskStage.EVIDENCE_REFRESHED);
            }
        } else if (issue.repeated(state.decisions())) {
            action = "STOP";
            stop = valid ? "REPEATED_ISSUE" : "INVALID_STRUCTURE";
        } else if (reason == Reason.MISSING_GOAL) {
            plan = revisePlanForRetry(mediaId, selected, plan, state.critique(), profile);
            AgentExecutionBudget.check("Replanner");
        } else {
            telemetry.incrementCurrent("criticRewriteOnlyRetries", 1);
        }

        AgentState.Decision decision = snapshot(state.round(), reason.name(), action, stop,
                issue.claimIndices(), issue.digest(), currentIds, addedIds);
        List<AgentState.Decision> history = new ArrayList<>(state.decisions());
        history.add(decision);
        telemetry.decision(decision);
        AgentState updated = new AgentState(state.goal(), plan, state.result(), state.critique(),
                state.round(), history, indices(full, next));
        if (mediaId != null) {
            checkpointService.saveCriticState(mediaId, updated, modeOf(profile));
            if (state.critique().passed()) {
                publishStage(mediaId, state.goal(), modeOf(profile),
                        "Critic 校验通过，正在整理结构化结果", TaskStage.CRITIC_PASSED);
            } else if (stop.isEmpty()) {
                publishStage(mediaId, state.goal(), modeOf(profile),
                        "Critic 未通过，正在定向修订", TaskStage.CRITIC_RETRY_REQUIRED);
            } else if (valid) {
                publishStage(mediaId, state.goal(), modeOf(profile),
                        "已停止修订，正在保留核验提示", TaskStage.ANALYSIS_COMPLETED_WITH_WARNINGS);
            }
        }
        return updated;
    }

    private AgentState.Decision snapshot(int round, String reason, String action, String stop,
                                         List<Integer> claims, String digest,
                                         List<String> selectedIds, List<String> addedIds) {
        var usage = telemetry.currentUsage();
        long remainingMs;
        try {
            remainingMs = AgentExecutionBudget.remainingMillis();
        } catch (AgentExecutionBudget.DeadlineExceededException e) {
            remainingMs = 0;
        }
        return new AgentState.Decision(round, reason, action, stop, claims, digest, selectedIds, addedIds,
                Math.max(0, maxRounds - round), remainingMs, Math.max(0, maxEstimatedTokens - usage.estimatedTokens()),
                maxEstimatedCost > 0 ? Math.max(0, maxEstimatedCost - usage.estimatedCost()) : null,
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

    private AgentState.AgentPlan revisePlanForRetry(Long mediaId,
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
            if (mediaId != null) {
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

    private void publishStage(Long mediaId,
                              String goal,
                              AnalysisMode mode,
                              String message,
                              TaskStage stage) {
        if (mediaId == null) return;
        taskEventService.publishAnalysis(mediaId, goal, mode,
                TaskStatus.of(TaskStatus.State.PROCESSING, message), stage);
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
