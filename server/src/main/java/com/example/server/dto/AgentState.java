package com.example.server.dto;

import java.util.List;

/**
 * 受控 AgentLoop 的显式状态：目标、计划、当前产物、Critic 反馈和轮次。
 */
public record AgentState(
        String goal,
        AgentPlan plan,
        AnalysisResult result,
        CriticResult critique,
        int round,
        List<Decision> decisions,
        List<Integer> segmentIndices
) {
    public AgentState(String goal, AgentPlan plan, AnalysisResult result, CriticResult critique, int round) {
        this(goal, plan, result, critique, round, List.of(), List.of());
    }

    public AgentState(String goal, AgentPlan plan, AnalysisResult result, CriticResult critique,
                      int round, List<Decision> decisions) {
        this(goal, plan, result, critique, round, decisions, List.of());
    }

    public AgentState {
        if (goal == null || goal.isBlank()) throw new IllegalArgumentException("agent goal is required");
        if (round < 0) throw new IllegalArgumentException("agent round cannot be negative");
        goal = goal.trim();
        decisions = decisions == null ? List.of() : List.copyOf(decisions);
        // 原始上下文的下标。草稿恢复给 Critic，修订恢复给下一轮 Executor。
        segmentIndices = segmentIndices == null ? List.of() : List.copyOf(segmentIndices);
    }

    /** 仅存 ID 与计数。selectedIds 为本轮所见，addedIds 为决定补入下一轮的新证据。 */
    public record Decision(
            int round, String reason, String action, String stopReason,
            List<Integer> claimIndices, String issueDigest,
            List<String> selectedIds, List<String> addedIds,
            int remainingRounds, long remainingMs, long remainingEstimatedTokens,
            Double remainingEstimatedCost, long modelCalls
    ) {
        public Decision {
            claimIndices = List.copyOf(claimIndices);
            selectedIds = List.copyOf(selectedIds);
            addedIds = List.copyOf(addedIds);
        }
    }

    public record AgentPlan(
            String understoodGoal,
            List<String> tasks
    ) {
        public AgentPlan {
            understoodGoal = understoodGoal == null ? "" : understoodGoal.trim();
            tasks = tasks == null ? List.of() : List.copyOf(tasks);
        }
    }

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
