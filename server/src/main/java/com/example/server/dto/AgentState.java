package com.example.server.dto;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.util.List;

/**
 * 受控 AgentLoop 的显式状态：目标、计划、当前产物、Critic 反馈、轮次与草稿元数据。
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record AgentState(
        String goal,
        AgentPlan plan,
        AnalysisResult result,
        CriticResult critique,
        int round,
        List<Decision> decisions,
        List<Integer> segmentIndices,
        DraftMeta meta
) {
    public AgentState(String goal, AgentPlan plan, AnalysisResult result, CriticResult critique, int round) {
        this(goal, plan, result, critique, round, List.of(), List.of(), null);
    }

    public AgentState(String goal, AgentPlan plan, AnalysisResult result, CriticResult critique,
                      int round, List<Decision> decisions) {
        this(goal, plan, result, critique, round, decisions, List.of(), null);
    }

    public AgentState(String goal, AgentPlan plan, AnalysisResult result, CriticResult critique,
                      int round, List<Decision> decisions, List<Integer> segmentIndices) {
        this(goal, plan, result, critique, round, decisions, segmentIndices, null);
    }

    public AgentState {
        if (goal == null || goal.isBlank()) throw new IllegalArgumentException("agent goal is required");
        if (round < 0) throw new IllegalArgumentException("agent round cannot be negative");
        goal = goal.trim();
        decisions = decisions == null ? List.of() : List.copyOf(decisions);
        // 原始上下文的下标。草稿恢复给 Critic，修订恢复给下一轮 Executor。
        segmentIndices = segmentIndices == null ? List.of() : List.copyOf(segmentIndices);
    }

    /**
     * 当前草稿的持久化元数据：保留草稿自身对应的消息/修订身份、草稿版本、权威上下文指纹，
     * 以及本轮草稿实际核验的片段下标（即使 decide() 将 segmentIndices 更新为下一轮选段也不丢失）。
     */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record DraftMeta(
            String messageId,
            String revisionId,
            long draftVersion,
            String contextVersion,
            List<Integer> draftIndices,
            List<String> draftSelectedIds
    ) {
        public DraftMeta(String messageId,
                         String revisionId,
                         long draftVersion,
                         String contextVersion,
                         List<Integer> draftIndices) {
            this(messageId, revisionId, draftVersion, contextVersion, draftIndices, List.of());
        }

        public DraftMeta {
            if (draftVersion < 0) throw new IllegalArgumentException("draftVersion cannot be negative");
            draftIndices = draftIndices == null ? List.of() : List.copyOf(draftIndices);
            draftSelectedIds = draftSelectedIds == null ? List.of() : List.copyOf(draftSelectedIds);
        }

        public DraftMeta withMessageId(String nextMessageId) {
            return new DraftMeta(
                    nextMessageId, revisionId, draftVersion, contextVersion, draftIndices, draftSelectedIds);
        }
    }

    /** 仅存 ID 与计数。selectedIds 为本轮所见，addedIds 为决定补入下一轮的新证据。 */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Decision(
            int round, String reason, String action, String stopReason,
            List<Integer> claimIndices, String issueDigest,
            List<String> selectedIds, List<String> addedIds,
            int remainingRounds, long remainingMs, long remainingEstimatedTokens,
            Double remainingEstimatedCost, long modelCalls
    ) {
        public Decision {
            claimIndices = claimIndices == null ? List.of() : List.copyOf(claimIndices);
            selectedIds = selectedIds == null ? List.of() : List.copyOf(selectedIds);
            addedIds = addedIds == null ? List.of() : List.copyOf(addedIds);
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record AgentPlan(
            String understoodGoal,
            List<String> tasks
    ) {
        public AgentPlan {
            understoodGoal = understoodGoal == null ? "" : understoodGoal.trim();
            tasks = tasks == null ? List.of() : List.copyOf(tasks);
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record CriticResult(
            boolean passed,
            List<String> feedback,
            List<String> missingRequirements,
            List<String> unsupportedClaims,
            List<Long> requiredTimestamps,
            String issueType
    ) {
        public CriticResult(boolean passed, List<String> feedback, List<String> missingRequirements,
                            List<String> unsupportedClaims, List<Long> requiredTimestamps) {
            this(passed, feedback, missingRequirements, unsupportedClaims, requiredTimestamps, "");
        }

        public CriticResult {
            feedback = feedback == null ? List.of() : List.copyOf(feedback);
            missingRequirements = missingRequirements == null ? List.of() : List.copyOf(missingRequirements);
            unsupportedClaims = unsupportedClaims == null ? List.of() : List.copyOf(unsupportedClaims);
            requiredTimestamps = requiredTimestamps == null ? List.of() : List.copyOf(requiredTimestamps);
            issueType = issueType == null ? "" : issueType.trim();
        }
    }
}
