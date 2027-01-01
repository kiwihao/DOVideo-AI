package com.example.server.service;

import com.example.server.dto.AgentState;
import com.example.server.dto.AnalysisResult;
import com.example.server.utils.AnalysisTaskKeys;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/** 模型只能描述问题。Java 根据本地核验、问题类型和历史记录决定可执行动作。 */
final class CriticRetryPolicy {
    enum Reason {
        PASSED("ACCEPT"), MISSING_FACT("RETRIEVE"), CITATION("CHECK_TIMESTAMP"),
        CONFLICT("CHECK_LATER"), CORRECTION("CHECK_LATER"), MISSING_GOAL("PATCH_GOAL"),
        STRUCTURE("REPAIR_STRUCTURE"), REWRITE("REWRITE");

        final String action;

        Reason(String action) {
            this.action = action;
        }

        boolean requiresEvidence() {
            return this == MISSING_FACT || this == CITATION || this == CONFLICT || this == CORRECTION;
        }
    }

    record Issue(Reason reason, List<Integer> claimIndices, String digest) {
        boolean repeated(List<AgentState.Decision> history) {
            return history.stream().anyMatch(d -> digest.equals(d.issueDigest()));
        }
    }

    static Issue identify(AnalysisResult result, AgentState.CriticResult critique, boolean validStructure) {
        Reason reason = reason(critique, validStructure);
        var claims = result == null ? List.<String>of() : result.conclusions();
        var unsupported = critique.unsupportedClaims().stream()
                .map(EvidenceVerificationService::normalize).toList();
        var indices = IntStream.range(0, claims.size())
                .filter(i -> unsupported.contains(EvidenceVerificationService.normalize(claims.get(i))))
                .boxed().toList();
        // 不把模型反复改写的描述、整段转写或用户原话存入轨迹。
        List<String> problems = switch (reason) {
            case MISSING_GOAL -> critique.missingRequirements();
            // 没有稳定目标的自由改写最多一次，避免模型换个说法重领机会。
            case STRUCTURE, REWRITE, PASSED -> List.of();
            default -> indices.stream().map(claims::get).toList();
        };
        String key = reason.name() + problems.stream().map(EvidenceVerificationService::normalize)
                .sorted().distinct().toList();
        return new Issue(reason, indices, AnalysisTaskKeys.goalDigest(key));
    }

    private static Reason reason(AgentState.CriticResult critique, boolean validStructure) {
        if (!validStructure) return Reason.STRUCTURE;
        if (critique.passed()) return Reason.PASSED;
        if ("CONFLICT".equals(critique.issueType())) return Reason.CONFLICT;
        if ("CORRECTION".equals(critique.issueType())) return Reason.CORRECTION;
        if ("CITATION".equals(critique.issueType()) || !critique.requiredTimestamps().isEmpty()) {
            return Reason.CITATION;
        }
        if ("MISSING_FACT".equals(critique.issueType()) || !critique.unsupportedClaims().isEmpty()) {
            return Reason.MISSING_FACT;
        }
        if (!critique.missingRequirements().isEmpty()) return Reason.MISSING_GOAL;
        if ("STRUCTURE".equals(critique.issueType())) return Reason.STRUCTURE;
        return Reason.REWRITE;
    }

    /** 仅目标遗漏时合并增量，旧结论和原引文不由新草稿替换。合并后仍要过完整 Critic。 */
    static AnalysisResult patchGoal(AnalysisResult previous, AnalysisResult patch) {
        if (patch == null) return null;
        var originals = previous.conclusions().stream().map(String::trim).collect(Collectors.toSet());
        var extraClaims = patch.conclusions().stream().map(String::trim)
                .filter(claim -> !claim.isBlank() && !originals.contains(claim)).toList();
        var extraEvidence = patch.evidence().stream().filter(e -> extraClaims.contains(e.claim())).toList();
        var sections = new LinkedHashMap<String, AnalysisResult.Section>();
        Stream.concat(previous.sections().stream(), patch.sections().stream()).forEach(section -> {
            if (section.key() == null || section.key().isBlank()) return;
            String key = section.key().trim();
            var items = section.items().stream().map(String::trim).filter(item -> !item.isBlank()).distinct().toList();
            if (items.isEmpty()) return;
            sections.merge(key, new AnalysisResult.Section(key, section.title(), items),
                    (original, extra) -> new AnalysisResult.Section(key, original.title(),
                            union(original.items(), extra.items())));
        });
        return new AnalysisResult(previous.title(),
                union(previous.conclusions(), extraClaims),
                union(previous.evidence(), extraEvidence),
                union(previous.suggestions(), patch.suggestions()),
                List.copyOf(sections.values()));
    }

    private static <T> List<T> union(List<T> original, List<T> extra) {
        return Stream.concat(original.stream(), extra.stream()).distinct().toList();
    }

    private CriticRetryPolicy() {}
}
