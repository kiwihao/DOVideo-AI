package com.example.server.dto;

import java.util.List;

public record RubricDefinition(
        List<String> requiredFacts,
        List<String> requirements,
        List<String> forbiddenClaims
) {
    public RubricDefinition {
        requiredFacts = List.copyOf(requiredFacts);
        requirements = List.copyOf(requirements);
        forbiddenClaims = forbiddenClaims == null ? List.of() : List.copyOf(forbiddenClaims);
        if (requiredFacts.isEmpty() || requirements.isEmpty()
                || requiredFacts.stream().anyMatch(String::isBlank)
                || requirements.stream().anyMatch(String::isBlank)
                || forbiddenClaims.stream().anyMatch(String::isBlank)) {
            throw new IllegalArgumentException("Rubric 必须包含明确的关键事实和任务要求");
        }
    }
}
