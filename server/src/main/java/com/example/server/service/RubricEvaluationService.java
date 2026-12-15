package com.example.server.service;

import com.example.server.dto.AnalysisResult;
import com.example.server.dto.RubricEvaluationResult;
import com.example.server.dto.RubricEvaluationResult.Dimension;
import com.example.server.service.RubricJudgeService.Judgment;
import com.example.server.service.mode.ModeProfile;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;

@Service
public class RubricEvaluationService {

    public static final String VERSION = "1.0";

    public RubricEvaluationResult evaluate(AnalysisResult answer, ModeProfile profile,
                                           Map<String, Object> metrics, Judgment judgment) {
        Dimension evidence = evidenceScore(metrics);
        Dimension structure = structureScore(answer, profile);
        Dimension goal = judgment.goalCompletion();
        Dimension fidelity = judgment.faithfulness();
        Dimension coverage = judgment.completeness();
        double total = (30 * goal.score() + 30 * fidelity.score() + 20 * evidence.score()
                + 10 * coverage.score() + 10 * structure.score()) / 4;
        boolean passed = total >= 80 && fidelity.score() >= 3 && judgment.criticalErrors().isEmpty();
        return new RubricEvaluationResult(goal, fidelity, evidence, coverage, structure,
                judgment.criticalErrors(), total, passed);
    }

    private Dimension evidenceScore(Map<String, Object> metrics) {
        double evidence = ((Number) metrics.get("evidenceSupportRate")).doubleValue();
        double claims = ((Number) metrics.get("claimEvidenceSupportRate")).doubleValue();
        return new Dimension(2 * (evidence + claims), String.format(Locale.ROOT,
                "原文与时间戳有效率 %.1f%%，结论证据绑定有效率 %.1f%%", evidence * 100, claims * 100));
    }

    private Dimension structureScore(AnalysisResult answer, ModeProfile profile) {
        List<String> missing = new ArrayList<>();
        if (answer.title().isBlank() || answer.title().equals("未命名分析")) missing.add("title");
        if (answer.conclusions().stream().allMatch(String::isBlank)) missing.add("conclusions");
        if (answer.evidence().isEmpty()) missing.add("evidence");
        for (String key : profile.requiredSectionKeys()) {
            boolean present = answer.sections().stream().anyMatch(section ->
                    key.equals(section.key()) && section.items().stream().anyMatch(item -> !item.isBlank()));
            if (!present) missing.add(key);
        }
        int required = 3 + profile.requiredSectionKeys().size();
        return new Dimension(4.0 * (required - missing.size()) / required,
                missing.isEmpty() ? "必要字段和段落完整" : "缺少有效内容：" + String.join("、", missing));
    }
}
