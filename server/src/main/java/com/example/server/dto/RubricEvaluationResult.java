package com.example.server.dto;

import java.util.List;

public record RubricEvaluationResult(
        Dimension goalCompletion,
        Dimension faithfulness,
        Dimension evidenceReliability,
        Dimension completeness,
        Dimension structure,
        List<String> criticalErrors,
        double totalScore,
        boolean passed
) {
    public record Dimension(double score, String reason) { }
}
