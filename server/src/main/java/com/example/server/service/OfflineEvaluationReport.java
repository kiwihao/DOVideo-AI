package com.example.server.service;

import com.example.server.dto.AnalysisMode;
import com.example.server.dto.RubricEvaluationResult;
import com.example.server.service.AgentTelemetry.ModelUsage;

import java.util.List;
import java.util.Map;
import java.util.Objects;

record OfflineEvaluationReport(
        String runId, String datasetHash, String rubricVersion, String generationModel, String judgeModel,
        long durationMs, Summary summary, List<CaseResult> cases, List<Calibration> calibration,
        Comparison comparison
) {
    enum Status { SCORED, SKIPPED_NO_RUBRIC, GENERATION_FAILED, JUDGE_FAILED }

    record Stage(long durationMs, ModelUsage usage) { }

    record CaseResult(String name, AnalysisMode mode, Status status, String failureType,
                      Map<String, Object> metrics, Stage generation, Stage judge, RubricEvaluationResult rubric) { }

    record Calibration(String name, boolean expectedPass, boolean expectedCriticalError,
                       Boolean matched, CaseResult result) { }

    record Summary(int total, int scored, int passed, int skipped, int generationFailures, int judgeFailures,
                   Double averageScore, Double passRate, ModelUsage generationUsage, ModelUsage judgeUsage,
                   int calibrationMatched, int calibrationFailures, ModelUsage calibrationUsage) { }

    record Comparison(String baselineRunId, String baselineModel, double averageScoreDelta, double passRateDelta) { }

    static Summary summarize(List<CaseResult> cases, List<Calibration> calibration) {
        List<RubricEvaluationResult> scores = cases.stream().map(CaseResult::rubric)
                .filter(Objects::nonNull).toList();
        int passed = (int) scores.stream().filter(RubricEvaluationResult::passed).count();
        double total = scores.stream().mapToDouble(RubricEvaluationResult::totalScore).sum();
        return new Summary(cases.size(), scores.size(), passed, count(cases, Status.SKIPPED_NO_RUBRIC),
                count(cases, Status.GENERATION_FAILED), count(cases, Status.JUDGE_FAILED),
                scores.isEmpty() ? null : total / scores.size(),
                scores.isEmpty() ? null : (double) passed / scores.size(),
                sum(cases.stream().map(CaseResult::generation).toList()),
                sum(cases.stream().map(CaseResult::judge).toList()),
                (int) calibration.stream().filter(item -> Boolean.TRUE.equals(item.matched())).count(),
                (int) calibration.stream().filter(item -> item.matched() == null).count(),
                sum(calibration.stream().map(item -> item.result().judge()).toList()));
    }

    private static int count(List<CaseResult> cases, Status status) {
        return (int) cases.stream().filter(item -> item.status() == status).count();
    }

    private static ModelUsage sum(List<Stage> stages) {
        return stages.stream().filter(Objects::nonNull).map(Stage::usage)
                .reduce(new ModelUsage(0, 0, 0, 0, 0), ModelUsage::plus);
    }

    static Comparison compare(OfflineEvaluationReport baseline, String datasetHash, String judgeModel,
                              Summary current) {
        if (baseline == null || !datasetHash.equals(baseline.datasetHash())
                || !RubricEvaluationService.VERSION.equals(baseline.rubricVersion())
                || !judgeModel.equals(baseline.judgeModel()) || current.scored() == 0
                || current.scored() != current.total() || current.scored() != baseline.summary().scored()
                || current.total() != baseline.summary().total()) {
            return null;
        }
        return new Comparison(baseline.runId(), baseline.generationModel(),
                current.averageScore() - baseline.summary().averageScore(),
                current.passRate() - baseline.summary().passRate());
    }
}
