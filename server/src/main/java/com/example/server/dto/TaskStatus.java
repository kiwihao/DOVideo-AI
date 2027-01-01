package com.example.server.dto;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

@JsonIgnoreProperties(ignoreUnknown = true)
public record TaskStatus(
        State state,
        String result,
        String message,
        TaskStage stage,
        String messageId,
        String revisionId,
        Long seq
) {

    public TaskStatus(State state, String result, String message) {
        this(state, result, message, null, null, null, null);
    }

    public enum State {
        NOT_STARTED,
        QUEUED,
        PROCESSING,
        COMPLETED,
        FAILED
    }

    public TaskStatus withMeta(TaskStage nextStage, String nextMessageId, String nextRevisionId, Long nextSeq) {
        return new TaskStatus(
                state,
                result,
                message,
                nextStage != null ? nextStage : stage,
                nextMessageId != null ? nextMessageId : messageId,
                nextRevisionId != null ? nextRevisionId : revisionId,
                nextSeq != null ? nextSeq : seq);
    }

    public static TaskStatus of(State state, String message) {
        return new TaskStatus(state, null, message);
    }

    public static TaskStatus completed(String result) {
        return new TaskStatus(State.COMPLETED, result, "任务完成");
    }

    public static TaskStatus completed(AgentState agentState) {
        AnalysisResult report = agentState.result();
        if (agentState.critique() != null && agentState.critique().passed()) {
            return completed(report.toMarkdown());
        }
        String warning = "分析已完成，质量校验未通过。";
        List<Integer> claimIndices = List.of();
        String prefix = "**待核验：** ";
        AgentState.CriticResult critique = agentState.critique();
        boolean citationFailed = critique != null && ("CITATION".equals(critique.issueType())
                || !critique.requiredTimestamps().isEmpty());
        if (!agentState.decisions().isEmpty()) {
            AgentState.Decision decision = agentState.decisions().getLast();
            citationFailed |= "CITATION".equals(decision.reason());
            claimIndices = decision.claimIndices().stream()
                    .filter(i -> i >= 0 && i < report.conclusions().size()).distinct().toList();
            if (!claimIndices.isEmpty()) {
                warning += "涉及第 " + claimIndices.stream().map(i -> String.valueOf(i + 1))
                        .collect(Collectors.joining("、")) + " 条结论。";
            }
            switch (decision.reason()) {
                case "CONFLICT" -> warning += "不同来源仍有分歧，最终事实待确认。";
                case "CORRECTION" -> warning += "后续变更尚未核清，最终结果未知。";
                case "MISSING_FACT", "CITATION" -> {
                    prefix = "**未知（证据不足）：** ";
                    warning += claimIndices.isEmpty() ? "证据不足，相关事实待核验。" : "证据不足，相关事实标记为未知。";
                }
                case "MISSING_GOAL" -> warning += "仍有遗漏的任务。";
                default -> { }
            }
        }
        warning += citationFailed ? "请查看原视频人工核验引文。" : "请结合时间戳证据人工核验。";
        String markdown = report.toMarkdown("待核验 · " + report.title(), Set.copyOf(claimIndices), prefix, !citationFailed);
        return new TaskStatus(State.COMPLETED, "> **结果提示：** " + warning + "\n\n" + markdown, warning);
    }
}
