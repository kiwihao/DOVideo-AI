package com.example.server.dto;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

@JsonIgnoreProperties(ignoreUnknown = true)
public record TaskEvent(
        TaskStatus.State state,
        String result,
        String message,
        TaskStage stage,
        String messageId,
        String revisionId,
        Long seq
) {

    public TaskEvent(TaskStatus.State state, String result, String message, TaskStage stage) {
        this(state, result, message, stage, null, null, null);
    }

    public static TaskEvent of(TaskStatus status, TaskStage stage) {
        TaskStage effectiveStage = stage != null ? stage : status.stage();
        return new TaskEvent(
                status.state(),
                status.result(),
                status.message(),
                effectiveStage,
                status.messageId(),
                status.revisionId(),
                status.seq());
    }

    public boolean terminal() {
        return state == TaskStatus.State.COMPLETED || state == TaskStatus.State.FAILED;
    }
}
