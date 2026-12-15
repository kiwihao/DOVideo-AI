package com.example.server.service;

import com.example.server.dto.AgentState;
import com.example.server.dto.AnalysisMode;
import com.example.server.dto.AnalysisResult;
import com.example.server.dto.RubricEvaluationResult;
import com.example.server.dto.RubricEvaluationResult.Dimension;
import com.example.server.dto.VideoContext;
import com.example.server.service.RubricJudgeService.Judgment;
import com.example.server.service.mode.ModeRegistry;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class RubricEvaluationServiceTest {
    private final ModeRegistry modes = new ModeRegistry();
    private final RubricEvaluationService scorer = new RubricEvaluationService();
    private final AgentEvaluationService rules = new AgentEvaluationService(null, new EvidenceVerificationService());
    private final VideoContext context = new VideoContext("offline://test", "核验日期", List.of(
            new VideoContext.VideoSegment(0, 1000, "计划8月1日上线", List.of("8月3日上线"), List.of())));
    private final AnalysisResult answer = answerAt(500);

    @Test
    void weightsAndIndependentGates() {
        var result = score(answer, judgment(3, 1, 4, List.of("断言8月3日")), AnalysisMode.GENERAL);
        assertEquals(70, result.totalScore());
        assertFalse(result.passed());
        assertEquals(100, score(answer, judgment(4, 4, 4, List.of()), AnalysisMode.GENERAL).totalScore());
        var lowFidelity = score(answer, judgment(4, 2, 4, List.of()), AnalysisMode.GENERAL);
        assertEquals(85, lowFidelity.totalScore());
        assertFalse(lowFidelity.passed());
        assertFalse(score(answer, judgment(4, 4, 4, List.of("禁止项")), AnalysisMode.GENERAL).passed());
        var boundary = score(answer, judgment(3, 3, 2, List.of()), AnalysisMode.GENERAL);
        assertEquals(80, boundary.totalScore());
        assertTrue(boundary.passed());
        assertFalse(score(answer, judgment(3, 3, 1, List.of()), AnalysisMode.GENERAL).passed());
    }

    @Test
    void calibrationRequiresExactViolationSetAndLowFaithfulness() {
        var reference = new OfflineAgentEvaluationRunner.ReferenceAnswer("反例", "日期", answer,
                false, List.of("错误甲", "错误乙"));
        assertTrue(reference.matches(score(answer,
                judgment(4, 2, 4, List.of("错误乙", "错误甲", "错误乙")), AnalysisMode.GENERAL)));
        assertFalse(reference.matches(score(answer,
                judgment(4, 2, 4, List.of("错误甲")), AnalysisMode.GENERAL)));
        assertFalse(reference.matches(score(answer,
                judgment(4, 2, 4, List.of("错误甲", "错误乙", "错误丙")), AnalysisMode.GENERAL)));
        assertFalse(reference.matches(score(answer,
                judgment(4, 3, 4, List.of("错误甲", "错误乙")), AnalysisMode.GENERAL)));
    }

    @Test
    void timestampAndClaimBindingUseOriginalEvidenceRules() {
        Judgment top = judgment(4, 4, 4, List.of());
        assertEquals(0, score(answerAt(1000), top, AnalysisMode.GENERAL).evidenceReliability().score());
        var unbound = new AnalysisResult("核验", List.of("不同结论"), answer.evidence(), List.of(), List.of());
        assertEquals(2, score(unbound, top, AnalysisMode.GENERAL).evidenceReliability().score());
    }

    @Test
    void missingAndBlankQuizAreNotCountedAsLearningSections() {
        var sections = modes.of(AnalysisMode.LEARNING).requiredSectionKeys().stream()
                .map(key -> new AnalysisResult.Section(key, key, List.of(key.equals("quiz") ? " " : "内容")))
                .toList();
        var draft = new AnalysisResult(answer.title(), answer.conclusions(), answer.evidence(), List.of(), sections);
        var result = score(draft, judgment(4, 4, 4, List.of()), AnalysisMode.LEARNING);
        assertEquals(24.0 / 7, result.structure().score());
        assertTrue(result.structure().reason().contains("quiz"));
    }

    private AnalysisResult answerAt(long timestamp) {
        String claim = "仍需核对日期";
        return new AnalysisResult("日期", List.of(claim),
                List.of(new AnalysisResult.Evidence(timestamp, "ASR", "计划8月1日上线", claim)),
                List.of(), List.of());
    }

    private Judgment judgment(int goal, int fidelity, int coverage, List<String> errors) {
        return new Judgment(new Dimension(goal, "目标"), new Dimension(fidelity, "事实"),
                new Dimension(coverage, "完整性"), errors);
    }

    private RubricEvaluationResult score(AnalysisResult result, Judgment judgment, AnalysisMode mode) {
        var state = new AgentState(context.userGoal(), null, result, null, 1);
        return scorer.evaluate(result, modes.of(mode), rules.evaluate(context, state), judgment);
    }
}
