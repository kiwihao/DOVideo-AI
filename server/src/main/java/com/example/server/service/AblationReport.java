package com.example.server.service;

import com.example.server.dto.AnalysisMode;
import com.example.server.dto.RubricEvaluationResult;
import com.example.server.service.AgentLoopService.AblationArm;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * P1-3 角色消融与 4 题校准门禁的结构化报告契约。
 * 严格保证：通过率以全部题数（total）为分母；生成失败、评审失败、缺少量表与校准拦截互斥单列；
 * 真实 provider Token 与估算 Token 分开统计并报告覆盖率；耗时按所有尝试样本（含失败）报 nearest-rank p50/p95。
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record AblationReport(
        String schemaVersion,
        String runId,
        String executionMode,
        String mode,
        Manifest manifest,
        CalibrationReport calibration,
        List<GroupSummary> groups,
        List<CaseEntry> cases,
        List<RegressionComparison> regressions
) {
    public static final String SCHEMA_VERSION = "p1-ablation-v1";

    public enum CaseStatus {
        SCORED,
        GENERATION_FAILED,
        JUDGE_FAILED,
        SKIPPED_NO_RUBRIC,
        CALIBRATION_FAILED
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Manifest(
            String datasetHash,
            String calibrationHash,
            String rubricVersion,
            String generationModel,
            String judgeModel,
            String promptVersion,
            boolean constrainedDecoding,
            Map<String, Object> requestSettings,
            Caps caps
    ) { }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Caps(
            int maxRounds,
            int maxModelCalls,
            long maxDurationMs,
            long maxEstimatedTokens,
            double maxEstimatedCost,
            int maxOutputTokens,
            double temperature,
            boolean constrainedDecoding
    ) {
        public static Caps referenceDefaults() {
            return new Caps(2, 5, 120_000L, 50_000L, 0D, 768, 0.0, true);
        }

        public AgentLoopService.ExperimentBudget toExperimentBudget() {
            return new AgentLoopService.ExperimentBudget(
                    maxRounds, maxDurationMs, maxEstimatedTokens, maxEstimatedCost, maxModelCalls);
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record CalibrationEntry(
            String name,
            String taskName,
            boolean expectedPass,
            List<String> expectedCriticalErrors,
            Boolean actualPass,
            List<String> actualCriticalErrors,
            Double faithfulnessScore,
            Boolean matched,
            String errorCode,
            long latencyMs
    ) { }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record CalibrationReport(
            String status,
            int required,
            int matched,
            int failures,
            String diagnostic,
            List<CalibrationEntry> entries,
            StageUsage usage,
            long latencyMs
    ) {
        public boolean passed() {
            return "PASSED".equals(status) && matched == required && failures == 0;
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record StageUsage(
            long requests,
            long failedRequests,
            Long providerInputTokens,
            Long providerOutputTokens,
            Long providerTotalTokens,
            Double providerTokenCoverage,
            long estimatedInputTokens,
            long estimatedOutputTokens,
            Map<String, Long> byRole
    ) {
        public static StageUsage empty() {
            return new StageUsage(0, 0, null, null, null, null, 0, 0, Map.of());
        }

        public static StageUsage merge(List<StageUsage> list) {
            long reqs = 0;
            long failed = 0;
            long estIn = 0;
            long estOut = 0;
            long provIn = 0;
            long provOut = 0;
            long provTotal = 0;
            long reportedRequests = 0;
            boolean anyIn = false;
            boolean anyOut = false;
            boolean anyTotal = false;
            Map<String, Long> roles = new LinkedHashMap<>();

            for (StageUsage u : list) {
                if (u == null) continue;
                reqs += u.requests();
                failed += u.failedRequests();
                estIn += u.estimatedInputTokens();
                estOut += u.estimatedOutputTokens();
                if (u.providerTokenCoverage() != null && u.requests() > 0) {
                    reportedRequests += Math.round(u.providerTokenCoverage() * u.requests());
                }
                if (u.providerInputTokens() != null) {
                    provIn += u.providerInputTokens();
                    anyIn = true;
                }
                if (u.providerOutputTokens() != null) {
                    provOut += u.providerOutputTokens();
                    anyOut = true;
                }
                if (u.providerTotalTokens() != null) {
                    provTotal += u.providerTotalTokens();
                    anyTotal = true;
                }
                if (u.byRole() != null) {
                    u.byRole().forEach((k, v) -> roles.merge(k, v, Long::sum));
                }
            }
            Double coverage = reqs == 0 ? null : Math.min(1.0, (double) reportedRequests / reqs);
            return new StageUsage(
                    reqs,
                    failed,
                    anyIn ? provIn : null,
                    anyOut ? provOut : null,
                    anyTotal ? provTotal : null,
                    coverage,
                    estIn,
                    estOut,
                    roles);
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record UsageBreakdown(StageUsage generation, StageUsage judge) { }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record LatencyStats(int n, long sumMs, Long p50Ms, Long p95Ms) {
        public static LatencyStats of(List<Long> values) {
            if (values == null || values.isEmpty()) {
                return new LatencyStats(0, 0L, null, null);
            }
            List<Long> sorted = new ArrayList<>(values);
            Collections.sort(sorted);
            long sum = 0L;
            for (long v : sorted) sum += v;
            return new LatencyStats(
                    sorted.size(),
                    sum,
                    nearestRank(sorted, 50),
                    nearestRank(sorted, 95));
        }

        private static long nearestRank(List<Long> sorted, int percentile) {
            int n = sorted.size();
            int rank = (int) Math.ceil((percentile / 100.0) * n);
            int idx = Math.max(0, Math.min(n - 1, rank - 1));
            return sorted.get(idx);
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record GroupLatency(LatencyStats generation, LatencyStats judging, long wallMs) { }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record GroupSummary(
            AblationArm arm,
            int total,
            int scored,
            int passed,
            Double passRate,
            int generationFailures,
            int judgeFailures,
            int skippedNoRubric,
            int unscoredCalibrationFailed,
            UsageBreakdown usage,
            GroupLatency latencyMs
    ) { }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record CaseEntry(
            String taskId,
            AblationArm arm,
            AnalysisMode mode,
            CaseStatus status,
            Boolean pass,
            Double score,
            Map<String, Double> dimensions,
            List<String> criticalErrors,
            List<String> initialIds,
            int rounds,
            List<String> selectedIds,
            List<String> addedIds,
            String stopReason,
            UsageBreakdown usage,
            CaseLatency latencyMs,
            String errorCode
    ) { }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record CaseLatency(long generationMs, Long judgingMs, long totalMs) { }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record RegressionPair(
            String taskId,
            CaseStatus baselineStatus,
            CaseStatus targetStatus,
            Boolean baselinePass,
            Boolean targetPass,
            Double baselineScore,
            Double targetScore,
            boolean baselinePassToScoredFail,
            boolean lostCoverage,
            Double scoreDelta
    ) { }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record RegressionComparison(
            AblationArm baselineArm,
            AblationArm targetArm,
            int pairedTasks,
            int baselinePassToScoredFailCount,
            int lostCoverageCount,
            Double meanScoreDelta,
            List<RegressionPair> pairs
    ) { }

    public static GroupSummary summarizeGroup(AblationArm arm, List<CaseEntry> armCases, long wallMs) {
        int total = armCases.size();
        int scored = 0;
        int passed = 0;
        int genFail = 0;
        int judgeFail = 0;
        int skipped = 0;
        int calFailed = 0;
        List<StageUsage> genUsages = new ArrayList<>();
        List<StageUsage> judgeUsages = new ArrayList<>();
        List<Long> genLatencies = new ArrayList<>();
        List<Long> judgeLatencies = new ArrayList<>();

        for (CaseEntry c : armCases) {
            switch (c.status()) {
                case SCORED -> {
                    scored++;
                    if (Boolean.TRUE.equals(c.pass())) passed++;
                }
                case GENERATION_FAILED -> genFail++;
                case JUDGE_FAILED -> judgeFail++;
                case SKIPPED_NO_RUBRIC -> skipped++;
                case CALIBRATION_FAILED -> calFailed++;
            }
            if (c.usage() != null) {
                genUsages.add(c.usage().generation());
                judgeUsages.add(c.usage().judge());
            }
            if (c.latencyMs() != null) {
                genLatencies.add(c.latencyMs().generationMs());
                if (c.latencyMs().judgingMs() != null) {
                    judgeLatencies.add(c.latencyMs().judgingMs());
                }
            }
        }
        // 通过率严格以全部题数（total）为分母，空集为 null。
        Double passRate = total == 0 ? null : (double) passed / total;
        return new GroupSummary(
                arm,
                total,
                scored,
                passed,
                passRate,
                genFail,
                judgeFail,
                skipped,
                calFailed,
                new UsageBreakdown(StageUsage.merge(genUsages), StageUsage.merge(judgeUsages)),
                new GroupLatency(LatencyStats.of(genLatencies), LatencyStats.of(judgeLatencies), wallMs));
    }

    /**
     * 计算逐题配对退化表：每个目标臂与 R0 以及紧邻前驱臂配对（R1 仅与 R0 配对，自动去重）。
     */
    public static List<RegressionComparison> computeRegressions(List<AblationArm> arms, List<CaseEntry> allCases) {
        Map<AblationArm, Map<String, CaseEntry>> byArm = new LinkedHashMap<>();
        for (AblationArm arm : arms) {
            byArm.put(arm, new LinkedHashMap<>());
        }
        for (CaseEntry c : allCases) {
            byArm.computeIfAbsent(c.arm(), k -> new LinkedHashMap<>()).put(c.taskId(), c);
        }

        List<RegressionComparison> result = new ArrayList<>();
        for (int i = 1; i < arms.size(); i++) {
            AblationArm target = arms.get(i);
            List<AblationArm> baselines = new ArrayList<>();
            if (arms.contains(AblationArm.R0) && target != AblationArm.R0) {
                baselines.add(AblationArm.R0);
            }
            AblationArm immediatePrior = arms.get(i - 1);
            if (!baselines.contains(immediatePrior)) {
                baselines.add(immediatePrior);
            }
            for (AblationArm base : baselines) {
                result.add(compareArms(base, target, byArm.getOrDefault(base, Map.of()),
                        byArm.getOrDefault(target, Map.of())));
            }
        }
        return result;
    }

    private static RegressionComparison compareArms(AblationArm baseArm,
                                                    AblationArm targetArm,
                                                    Map<String, CaseEntry> baseMap,
                                                    Map<String, CaseEntry> targetMap) {
        List<RegressionPair> pairs = new ArrayList<>();
        int regressed = 0;
        int lostCoverage = 0;
        double deltaSum = 0.0;
        int deltaCount = 0;

        for (Map.Entry<String, CaseEntry> entry : baseMap.entrySet()) {
            String taskId = entry.getKey();
            CaseEntry base = entry.getValue();
            CaseEntry target = targetMap.get(taskId);
            if (target == null) continue;

            boolean passToFail = base.status() == CaseStatus.SCORED
                    && Boolean.TRUE.equals(base.pass())
                    && target.status() == CaseStatus.SCORED
                    && Boolean.FALSE.equals(target.pass());
            boolean coverageLoss = base.status() == CaseStatus.SCORED
                    && target.status() != CaseStatus.SCORED;
            Double scoreDelta = (base.score() != null && target.score() != null)
                    ? target.score() - base.score()
                    : null;

            if (passToFail) regressed++;
            if (coverageLoss) lostCoverage++;
            if (scoreDelta != null) {
                deltaSum += scoreDelta;
                deltaCount++;
            }
            pairs.add(new RegressionPair(
                    taskId, base.status(), target.status(),
                    base.pass(), target.pass(), base.score(), target.score(),
                    passToFail, coverageLoss, scoreDelta));
        }

        return new RegressionComparison(
                baseArm,
                targetArm,
                pairs.size(),
                regressed,
                lostCoverage,
                deltaCount == 0 ? null : deltaSum / deltaCount,
                pairs);
    }

    public static Map<String, Double> extractDimensions(RubricEvaluationResult rubric) {
        if (rubric == null) return null;
        Map<String, Double> dims = new LinkedHashMap<>();
        dims.put("goalCompletion", rubric.goalCompletion().score());
        dims.put("faithfulness", rubric.faithfulness().score());
        dims.put("evidenceReliability", rubric.evidenceReliability().score());
        dims.put("completeness", rubric.completeness().score());
        dims.put("structure", rubric.structure().score());
        return dims;
    }

    /** 计算 20 题 4 臂参考预算的理论调用上限（供文档与 Python 校验复用）。 */
    public static RequestCeiling calculateCeiling(int taskCount, int maxModelCallsPerCase, int calibrationCases) {
        int nominalFirstPass = taskCount * (1 + 2 + 5 + 5) + taskCount * 4 + calibrationCases;
        int hardCeiling = taskCount * 4 * (maxModelCallsPerCase + 1) + calibrationCases;
        return new RequestCeiling(nominalFirstPass, hardCeiling);
    }

    public record RequestCeiling(int nominalFirstPassMax, int hardCeiling) { }
}
