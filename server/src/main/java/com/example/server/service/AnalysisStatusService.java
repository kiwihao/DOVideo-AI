package com.example.server.service;

import com.example.server.dto.AgentState;
import com.example.server.dto.AnalysisMode;
import com.example.server.dto.AnalysisRunRecord;
import com.example.server.dto.TaskStage;
import com.example.server.dto.TaskStatus;
import org.springframework.stereotype.Service;

@Service
public class AnalysisStatusService {

    private final AgentCheckpointService checkpointService;
    private final AnalysisDispatchService dispatchService;

    public AnalysisStatusService(AgentCheckpointService checkpointService,
                                 AnalysisDispatchService dispatchService) {
        this.checkpointService = checkpointService;
        this.dispatchService = dispatchService;
    }

    public TaskStatus current(Long mediaId, String goal) {
        return current(mediaId, goal, AnalysisMode.GENERAL);
    }

    public TaskStatus current(Long mediaId, String goal, AnalysisMode mode) {
        return snapshot(mediaId, goal, mode);
    }

    /**
     * 基于 MySQL 真源返回单次一致的状态快照，严格执行优先级：
     * 1) 待执行队列/修订（QUEUED / REVISION_PENDING）高于上一代旧结果；
     * 2) 当前代际终态失败高于任何旧结果；
     * 3) 当前代际已提交终态结果高于残留 active 键；
     * 4) 任意中间阶段（含 RETRYING、EXECUTOR_COMPLETED 等）即使缺少 Redis active 键仍返回 PROCESSING；
     * 5) 仅当运行头与历史检查点均缺失时才返回 NOT_STARTED。
     */
    public TaskStatus snapshot(Long mediaId, String goal, AnalysisMode mode) {
        AnalysisMode resolvedMode = mode == null ? AnalysisMode.GENERAL : mode;
        AgentCheckpointService.StatusSnapshot snap = checkpointService.snapshot(mediaId, goal, resolvedMode);
        AnalysisRunRecord run = snap.run();
        AgentState result = snap.result();

        if (run != null) {
            if (run.isPending() || snap.pendingRevision()) {
                TaskStage stage = run.stage() != null
                        ? run.stage()
                        : (run.isRevision() ? TaskStage.REVISION_PENDING : TaskStage.QUEUED);
                return TaskStatus.of(TaskStatus.State.QUEUED, statusMessage(stage))
                        .withMeta(stage, run.messageId(), run.revisionId(), run.seq());
            }
            if (run.isTerminalFailure()) {
                TaskStage stage = run.stage() != null ? run.stage() : TaskStage.FAILED;
                return TaskStatus.of(TaskStatus.State.FAILED, failureMessage(run))
                        .withMeta(stage, run.messageId(), run.revisionId(), run.seq());
            }
            if (run.phase() == AnalysisRunRecord.Phase.COMPLETED && result != null && result.result() != null) {
                TaskStage stage = run.stage() != null ? run.stage() : TaskStage.COMPLETED;
                return TaskStatus.completed(result)
                        .withMeta(stage, run.messageId(), run.revisionId(), run.seq());
            }
            if (!run.isTerminal()) {
                TaskStage stage = run.stage() != null ? run.stage() : snap.stage();
                return TaskStatus.of(TaskStatus.State.PROCESSING, statusMessage(stage))
                        .withMeta(stage, run.messageId(), run.revisionId(), run.seq());
            }
        }

        // 兼容无 v2 run 头的历史检查点
        if (snap.pendingRevision()) {
            return TaskStatus.of(TaskStatus.State.QUEUED, statusMessage(TaskStage.REVISION_PENDING))
                    .withMeta(TaskStage.REVISION_PENDING, null, null, null);
        }
        if (result != null && result.result() != null) {
            TaskStage stage = snap.stage() != null ? snap.stage() : TaskStage.COMPLETED;
            return TaskStatus.completed(result).withMeta(stage, null, null, null);
        }

        TaskStage stage = snap.stage();
        if (stage == TaskStage.BUDGET_EXHAUSTED) {
            return TaskStatus.of(TaskStatus.State.FAILED, "Agent 已达到本次任务预算，请调整目标后重试")
                    .withMeta(stage, null, null, null);
        }
        if (stage == TaskStage.CONTEXT_CHANGED) {
            return TaskStatus.of(TaskStatus.State.FAILED, "视频上下文已变化，已停止恢复草稿，请重新提交分析")
                    .withMeta(stage, null, null, null);
        }
        if (stage == TaskStage.UNVERIFIED_DRAFT) {
            return TaskStatus.of(TaskStatus.State.FAILED, "历史草稿缺少可校验元数据，请重新提交分析")
                    .withMeta(stage, null, null, null);
        }
        if (stage == TaskStage.FAILED || stage == TaskStage.DEAD_LETTERED) {
            return TaskStatus.of(TaskStatus.State.FAILED, "分析失败，请稍后重试")
                    .withMeta(stage, null, null, null);
        }
        if (isIntermediateStage(stage)) {
            return TaskStatus.of(TaskStatus.State.PROCESSING, statusMessage(stage))
                    .withMeta(stage, null, null, null);
        }
        if (dispatchService != null && dispatchService.isActive(mediaId, goal, resolvedMode)) {
            TaskStatus.State state = stage == null || stage == TaskStage.QUEUED
                    ? TaskStatus.State.QUEUED
                    : TaskStatus.State.PROCESSING;
            return TaskStatus.of(state, statusMessage(stage)).withMeta(stage, null, null, null);
        }
        return TaskStatus.of(TaskStatus.State.NOT_STARTED, "尚未提交分析任务");
    }

    public TaskStage stage(Long mediaId, String goal) {
        return stage(mediaId, goal, AnalysisMode.GENERAL);
    }

    public TaskStage stage(Long mediaId, String goal, AnalysisMode mode) {
        return snapshot(mediaId, goal, mode).stage();
    }

    private boolean isIntermediateStage(TaskStage stage) {
        if (stage == null) return false;
        return switch (stage) {
            case CONSUMING, VIDEO_CONTEXT, CONTEXT_COMPLETED, CHUNKS_COMPLETED, RETRIEVAL,
                    AGENT_LOOP, PLAN_COMPLETED, EXECUTOR_STARTED, EXECUTOR_COMPLETED,
                    CRITIC_STARTED, CRITIC_PASSED, CRITIC_RETRY_REQUIRED, EVIDENCE_REFRESHED,
                    RETRYING, REVISION_APPLIED, MANUAL_REPLAY -> true;
            default -> false;
        };
    }

    private String failureMessage(AnalysisRunRecord run) {
        return switch (run.phase()) {
            case BUDGET_EXHAUSTED -> "Agent 已达到本次任务预算，请调整目标后重试";
            case CONTEXT_CHANGED -> "视频上下文已变化，已停止恢复草稿，请重新提交分析";
            case UNVERIFIED_DRAFT -> "历史草稿缺少可校验元数据，请重新提交分析";
            case DEAD_LETTERED -> "分析失败，已进入人工处理队列";
            default -> "分析失败，请稍后重试";
        };
    }

    private String statusMessage(TaskStage stage) {
        if (stage == null || stage == TaskStage.QUEUED) return "任务已排队";
        return switch (stage) {
            case REVISION_PENDING -> "修订任务已排队，等待应用新计划";
            case REVISION_APPLIED -> "修订计划已生效，正在开始执行";
            case MANUAL_REPLAY -> "失败任务已重新入队，等待执行";
            case CONSUMING -> "视频分析任务开始执行";
            case VIDEO_CONTEXT, CONTEXT_COMPLETED -> "正在解析视频语音和关键画面";
            case CHUNKS_COMPLETED, RETRIEVAL -> "正在检索与目标相关的视频证据";
            case AGENT_LOOP -> "多模态上下文已就绪，Agent 正在分析";
            case PLAN_COMPLETED -> "Planner 已完成任务拆解";
            case EXECUTOR_STARTED -> "Executor 正在生成结构化产物";
            case EXECUTOR_COMPLETED -> "Executor 草稿已保存，等待 Critic 核验";
            case CRITIC_STARTED -> "Critic 正在核验结论和证据";
            case CRITIC_PASSED -> "Critic 校验通过，正在整理结构化结果";
            case CRITIC_RETRY_REQUIRED, EVIDENCE_REFRESHED -> "正在根据 Critic 反馈补充证据";
            case RETRYING -> "任务执行异常，正在自动重试";
            default -> "正在分析视频";
        };
    }
}
