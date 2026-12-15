package com.example.server.service;

import com.example.server.dto.AnalysisMode;
import com.example.server.dto.RubricEvaluationResult;
import com.example.server.service.AgentTelemetry.ModelUsage;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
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

    @JsonIgnoreProperties("expectedCriticalError") // 允许读取旧版基线报告
    record Calibration(String name, boolean expectedPass, List<String> expectedCriticalErrors,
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

    record DatasetHashes(String canonical, String legacyCrlf) {
        static DatasetHashes from(byte[] dataset) throws NoSuchAlgorithmException {
            String lf = new String(dataset, StandardCharsets.UTF_8).replace("\r\n", "\n").replace('\r', '\n');
            // 新报告只写 LF 哈希。旧版 Windows 报告可能使用同一份数据的 CRLF 哈希。
            return new DatasetHashes(sha256(lf), sha256(lf.replace("\n", "\r\n")));
        }

        private static String sha256(String text) throws NoSuchAlgorithmException {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(text.getBytes(StandardCharsets.UTF_8)));
        }

        boolean matches(String hash) {
            return canonical.equals(hash) || legacyCrlf.equals(hash);
        }
    }

    static Comparison compare(OfflineEvaluationReport baseline, DatasetHashes hashes, String judgeModel,
                              Summary current) {
        if (baseline == null || !hashes.matches(baseline.datasetHash())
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
