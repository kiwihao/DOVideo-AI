package com.example.server.service;

import com.example.server.dto.AnalysisMode;
import com.example.server.service.AblationReport.CaseEntry;
import com.example.server.service.AblationReport.CaseLatency;
import com.example.server.service.AblationReport.CaseStatus;
import com.example.server.service.AblationReport.GroupSummary;
import com.example.server.service.AblationReport.LatencyStats;
import com.example.server.service.AblationReport.RegressionComparison;
import com.example.server.service.AblationReport.StageUsage;
import com.example.server.service.AblationReport.UsageBreakdown;
import com.example.server.service.AgentLoopService.AblationArm;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/** UNIT_MOCK: P1-3 报告总分母划分、逐题配对退化（含 R1 去重）、真实/估算 Token 覆盖率与百分位延迟。 */
class OfflineEvaluationReportTest {

    @Test
    void denominatorPartition() {
        List<CaseEntry> entries = List.of(
                scored("q1", AblationArm.R0, true, 92.0, 100, 50, usage(1, 0, 100L, 40L, 1.0)),
                scored("q2", AblationArm.R0, false, 60.0, 200, 60, usage(1, 0, 100L, 40L, 1.0)),
                unscored("q3", AblationArm.R0, CaseStatus.GENERATION_FAILED, 300, null, usage(2, 1, null, null, 0.0)),
                unscored("q4", AblationArm.R0, CaseStatus.JUDGE_FAILED, 150, 80L, usage(1, 0, 80L, 20L, 1.0)),
                unscored("q5", AblationArm.R0, CaseStatus.SKIPPED_NO_RUBRIC, 120, null, usage(1, 0, 90L, 30L, 1.0))
        );

        GroupSummary group = AblationReport.summarizeGroup(AblationArm.R0, entries, 999L);
        assertEquals(5, group.total());
        assertEquals(2, group.scored());
        assertEquals(1, group.passed());
        assertEquals(1, group.generationFailures());
        assertEquals(1, group.judgeFailures());
        assertEquals(1, group.skippedNoRubric());
        assertEquals(0, group.unscoredCalibrationFailed());
        assertEquals(group.total(), group.scored() + group.generationFailures()
                + group.judgeFailures() + group.skippedNoRubric() + group.unscoredCalibrationFailed());
        // 分母必须是全部题数 5（1/5 = 0.2），而非仅已评分题数 2（1/2 = 0.5）。
        assertEquals(0.2, group.passRate(), 1e-9);

        GroupSummary empty = AblationReport.summarizeGroup(AblationArm.R1, List.of(), 0L);
        assertNull(empty.passRate());
        assertEquals(0, empty.total());
    }

    @Test
    void pairedRegressions() {
        List<CaseEntry> cases = List.of(
                // q1: R0 通过(90) -> R1 通过(92) -> R2 退化失败(70) -> R3 恢复通过(95)
                scored("q1", AblationArm.R0, true, 90.0, 100, 40, StageUsage.empty()),
                scored("q1", AblationArm.R1, true, 92.0, 110, 40, StageUsage.empty()),
                scored("q1", AblationArm.R2, false, 70.0, 150, 40, StageUsage.empty()),
                scored("q1", AblationArm.R3, true, 95.0, 180, 40, StageUsage.empty()),
                // q2: R0 通过(85) -> R1 生成失败（覆盖丢失） -> R2 通过(88) -> R3 通过(90)
                scored("q2", AblationArm.R0, true, 85.0, 100, 40, StageUsage.empty()),
                unscored("q2", AblationArm.R1, CaseStatus.GENERATION_FAILED, 120, null, StageUsage.empty()),
                scored("q2", AblationArm.R2, true, 88.0, 150, 40, StageUsage.empty()),
                scored("q2", AblationArm.R3, true, 90.0, 180, 40, StageUsage.empty())
        );

        List<RegressionComparison> regressions = AblationReport.computeRegressions(
                List.of(AblationArm.R0, AblationArm.R1, AblationArm.R2, AblationArm.R3), cases);

        // R1 仅与 R0 对比一次（去重），R2 与 R0/R1 对比，R3 与 R0/R2 对比 => 共 5 组配对。
        assertEquals(5, regressions.size());
        assertEquals(AblationArm.R0, regressions.get(0).baselineArm());
        assertEquals(AblationArm.R1, regressions.get(0).targetArm());
        assertEquals(0, regressions.get(0).baselinePassToScoredFailCount());
        assertEquals(1, regressions.get(0).lostCoverageCount());
        assertEquals(2.0, regressions.get(0).meanScoreDelta(), 1e-9);

        RegressionComparison r0ToR2 = regressions.stream()
                .filter(r -> r.baselineArm() == AblationArm.R0 && r.targetArm() == AblationArm.R2)
                .findFirst().orElseThrow();
        assertEquals(1, r0ToR2.baselinePassToScoredFailCount());
        assertEquals(0, r0ToR2.lostCoverageCount());
        assertEquals((-20.0 + 3.0) / 2.0, r0ToR2.meanScoreDelta(), 1e-9);
    }

    @Test
    void usageCoverageAndPercentiles() {
        StageUsage u1 = new StageUsage(2, 0, 200L, 80L, 280L, 1.0, 210, 85, Map.of("PLANNER", 1L, "EXECUTOR", 1L));
        StageUsage u2 = new StageUsage(2, 1, null, null, null, 0.0, 190, 0, Map.of("EXECUTOR", 2L));
        StageUsage merged = StageUsage.merge(List.of(u1, u2));

        assertEquals(4L, merged.requests());
        assertEquals(1L, merged.failedRequests());
        assertEquals(200L, merged.providerInputTokens());
        assertEquals(80L, merged.providerOutputTokens());
        assertEquals(280L, merged.providerTotalTokens());
        // 4 次请求中 2 次上报了真实 provider token -> 覆盖率 0.5，估算 Token 分开统计。
        assertEquals(0.5, merged.providerTokenCoverage(), 1e-9);
        assertEquals(400L, merged.estimatedInputTokens());
        assertEquals(85L, merged.estimatedOutputTokens());
        assertEquals(3L, merged.byRole().get("EXECUTOR"));

        // Nearest-rank p50/p95 across 10 attempted cases (including failures).
        LatencyStats stats = LatencyStats.of(List.of(50L, 10L, 100L, 20L, 80L, 40L, 90L, 30L, 70L, 60L));
        assertEquals(10, stats.n());
        assertEquals(550L, stats.sumMs());
        assertEquals(50L, stats.p50Ms());
        assertEquals(100L, stats.p95Ms());

        // 20 题参考调用上限（无修复名义上限 344，硬上限 484）。
        var ceiling = AblationReport.calculateCeiling(20, 5, 4);
        assertEquals(344, ceiling.nominalFirstPassMax());
        assertEquals(484, ceiling.hardCeiling());
    }

    private CaseEntry scored(String id, AblationArm arm, boolean pass, double score,
                             long genMs, long judgeMs, StageUsage genUsage) {
        return new CaseEntry(id, arm, AnalysisMode.GENERAL, CaseStatus.SCORED, pass, score,
                Map.of("faithfulness", pass ? 4.0 : 2.0), List.of(), List.of("S0.A"), 1,
                List.of("S0.A"), List.of(), "PASSED",
                new UsageBreakdown(genUsage, StageUsage.empty()),
                new CaseLatency(genMs, judgeMs, genMs + judgeMs), null);
    }

    private CaseEntry unscored(String id, AblationArm arm, CaseStatus status,
                               long genMs, Long judgeMs, StageUsage genUsage) {
        return new CaseEntry(id, arm, AnalysisMode.GENERAL, status, null, null,
                null, null, List.of("S0.A"), 0, List.of("S0.A"), List.of(), status.name(),
                new UsageBreakdown(genUsage, StageUsage.empty()),
                new CaseLatency(genMs, judgeMs, genMs + (judgeMs == null ? 0L : judgeMs)), status.name());
    }

    private StageUsage usage(long reqs, long failed, Long in, Long out, double cov) {
        return new StageUsage(reqs, failed, in, out,
                in == null || out == null ? null : in + out, cov, 100, 40, Map.of("EXECUTOR", reqs));
    }
}
