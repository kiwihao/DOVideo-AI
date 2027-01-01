package com.example.server.dto;

import com.example.server.utils.AnalysisTaskKeys;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;

/**
 * 持久化于 {@code agent_checkpoints(media_id, "run:" + goalDigest)} 的任务运行头记录。
 * 位于 {@code goal:{digest}:*} 删除前缀之外，用来串联同一任务键跨重试、跨重启和跨业务修订的
 * 身份（messageId/revisionId）、单调代际/围栏（generation/fence/seq）和终态历史。
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record AnalysisRunRecord(
        String action,
        String messageId,
        String revisionId,
        String canonicalHash,
        long generation,
        long fence,
        long seq,
        Phase phase,
        TaskStage stage,
        int failures,
        int recoveryCount,
        AnalysisTaskMsg dispatchPayload,
        Long retryAtEpochMs,
        TerminalSnapshot previousTerminal,
        Long failureLedgerId,
        String errorCode,
        String errorDetail,
        List<String> completedMessageIds,
        List<String> fulfilledRevisionIds,
        Boolean dlqPending
) {
    private static final int MAX_RECENT_IDS = 32;

    public AnalysisRunRecord(
            String action,
            String messageId,
            String revisionId,
            String canonicalHash,
            long generation,
            long fence,
            long seq,
            Phase phase,
            TaskStage stage,
            int failures,
            int recoveryCount,
            AnalysisTaskMsg dispatchPayload,
            Long retryAtEpochMs,
            TerminalSnapshot previousTerminal,
            Long failureLedgerId,
            String errorCode,
            String errorDetail,
            List<String> completedMessageIds,
            List<String> fulfilledRevisionIds) {
        this(action, messageId, revisionId, canonicalHash, generation, fence, seq,
                phase, stage, failures, recoveryCount, dispatchPayload, retryAtEpochMs,
                previousTerminal, failureLedgerId, errorCode, errorDetail,
                completedMessageIds, fulfilledRevisionIds, null);
    }

    public AnalysisRunRecord {
        completedMessageIds = completedMessageIds == null ? List.of() : List.copyOf(completedMessageIds);
        fulfilledRevisionIds = fulfilledRevisionIds == null ? List.of() : List.copyOf(fulfilledRevisionIds);
    }

    public boolean isDlqPending() {
        return Boolean.TRUE.equals(dlqPending);
    }

    public enum Phase {
        QUEUED,
        REVISION_PENDING,
        PROCESSING,
        RETRYING,
        COMPLETED,
        FAILED,
        BUDGET_EXHAUSTED,
        DEAD_LETTERED,
        CONTEXT_CHANGED,
        UNVERIFIED_DRAFT;

        public boolean isTerminal() {
            return switch (this) {
                case COMPLETED, FAILED, BUDGET_EXHAUSTED, DEAD_LETTERED,
                        CONTEXT_CHANGED, UNVERIFIED_DRAFT -> true;
                default -> false;
            };
        }

        public boolean isTerminalFailure() {
            return isTerminal() && this != COMPLETED;
        }

        public boolean isPending() {
            return this == QUEUED || this == REVISION_PENDING;
        }
    }

    public boolean isTerminal() {
        return phase != null && phase.isTerminal();
    }

    public boolean isTerminalFailure() {
        return phase != null && phase.isTerminalFailure();
    }

    public boolean isPending() {
        return phase != null && phase.isPending();
    }

    public boolean isRevision() {
        return AnalysisTaskMsg.REVISE_ANALYSIS.equals(action);
    }

    public TerminalSnapshot toTerminalSnapshot() {
        if (!isTerminal()) return previousTerminal;
        return new TerminalSnapshot(
                action, messageId, revisionId, canonicalHash, generation, fence,
                phase, stage, failureLedgerId, errorCode, errorDetail);
    }

    public static List<String> appendBounded(List<String> existing, String id) {
        if (id == null || id.isBlank()) return existing == null ? List.of() : List.copyOf(existing);
        LinkedHashSet<String> set = new LinkedHashSet<>(existing == null ? List.of() : existing);
        set.remove(id);
        set.add(id);
        List<String> list = new ArrayList<>(set);
        if (list.size() > MAX_RECENT_IDS) {
            return List.copyOf(list.subList(list.size() - MAX_RECENT_IDS, list.size()));
        }
        return List.copyOf(list);
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record TerminalSnapshot(
            String action,
            String messageId,
            String revisionId,
            String canonicalHash,
            long generation,
            long fence,
            Phase phase,
            TaskStage stage,
            Long failureLedgerId,
            String errorCode,
            String errorDetail
    ) { }

    /** 任务键 K = (mediaId, goalDigest(goal, mode))。 */
    public record RunKey(Long mediaId, String goal, AnalysisMode mode, String goalDigest) {
        public RunKey {
            if (mediaId == null) throw new IllegalArgumentException("mediaId is required");
            if (goal == null || goal.isBlank()) throw new IllegalArgumentException("goal is required");
            mode = mode == null ? AnalysisMode.GENERAL : mode;
            goal = goal.trim();
            goalDigest = (goalDigest == null || goalDigest.isBlank())
                    ? AnalysisTaskKeys.goalDigest(goal, mode)
                    : goalDigest;
        }

        public static RunKey of(Long mediaId, String goal, AnalysisMode mode) {
            AnalysisMode resolved = mode == null ? AnalysisMode.GENERAL : mode;
            String normalized = goal == null ? "" : goal.trim();
            return new RunKey(mediaId, normalized, resolved, AnalysisTaskKeys.goalDigest(normalized, resolved));
        }
    }

    /** 消费者接管后的围栏令牌：所有写操作均需在行锁下校验 (messageId, generation, fence)。 */
    public record RunToken(
            RunKey key,
            String messageId,
            String revisionId,
            long generation,
            long fence
    ) {
        public RunToken {
            if (key == null) throw new IllegalArgumentException("run key is required");
            if (messageId == null || messageId.isBlank()) throw new IllegalArgumentException("messageId is required");
        }

        public Long mediaId() { return key.mediaId(); }
        public String goal() { return key.goal(); }
        public AnalysisMode mode() { return key.mode(); }
        public String goalDigest() { return key.goalDigest(); }
        public boolean isRevision() { return revisionId != null && !revisionId.isBlank(); }
    }
}
