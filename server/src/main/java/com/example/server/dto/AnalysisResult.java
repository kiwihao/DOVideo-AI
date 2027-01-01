package com.example.server.dto;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;

import java.util.List;
import java.util.Set;

/**
 * 固定 Agent 产物结构，避免模型只返回一段无法继续处理的自由文本。
 */
public record AnalysisResult(
        String title,
        List<String> conclusions,
        List<Evidence> evidence,
        List<String> suggestions,
        List<Section> sections
) {
    public AnalysisResult {
        title = title == null ? "未命名分析" : title.trim();
        conclusions = conclusions == null ? List.of() : List.copyOf(conclusions);
        evidence = evidence == null ? List.of() : List.copyOf(evidence);
        suggestions = suggestions == null ? List.of() : List.copyOf(suggestions);
        // 模式化产物段落。GENERAL 模式不产出,反序列化缺省时为 null → 归一为空 → 渲染与原来一致。
        sections = sections == null ? List.of() : List.copyOf(sections);
    }

    public record Evidence(
            long timestampMs,
            String source,
            String content,
            String claim
    ) {
        @JsonCreator(mode = JsonCreator.Mode.PROPERTIES)
        private static Evidence fromJson(@JsonProperty(value = "timestampMs", required = true) JsonNode timestamp,
                                         @JsonProperty("source") String source,
                                         @JsonProperty("content") String content,
                                         @JsonProperty("claim") String claim) {
            if (timestamp == null || !timestamp.isIntegralNumber() || !timestamp.canConvertToLong()) {
                throw new IllegalArgumentException("evidence timestamp must be an integer");
            }
            return new Evidence(timestamp.longValue(), source, content, claim);
        }

        public Evidence {
            if (timestampMs < 0) throw new IllegalArgumentException("evidence timestamp cannot be negative");
            source = source == null ? "UNKNOWN" : source.trim();
            content = content == null ? "" : content.trim();
            claim = claim == null ? "" : claim.trim();
        }
    }

    /**
     * 模式化产物的一个段落:{@code key} 供程序识别(如 outline/quiz/highlights),
     * {@code title} 面向用户展示,{@code items} 为该段落的要点列表。
     */
    public record Section(String key, String title, List<String> items) {
        public Section {
            key = key == null ? "" : key.trim();
            title = title == null ? "" : title.trim();
            items = items == null ? List.of() : List.copyOf(items);
        }
    }

    public String toMarkdown() {
        return toMarkdown(title, Set.of(), "", true);
    }

    String toMarkdown(String displayTitle, Set<Integer> flaggedClaims, String prefix, boolean showEvidence) {
        StringBuilder result = new StringBuilder("## ").append(displayTitle).append("\n\n## 核心结论\n");
        for (int i = 0; i < conclusions.size(); i++) {
            result.append("- ");
            if (flaggedClaims.contains(i)) result.append(prefix);
            result.append(conclusions.get(i)).append('\n');
        }
        result.append("\n## 视频证据\n");
        if (showEvidence) {
            evidence.forEach(item -> result.append("- [")
                    .append(formatTime(item.timestampMs()))
                    .append("] ")
                    .append(item.source())
                    .append("：")
                    .append(item.content())
                    .append('\n'));
        } else {
            result.append("本次引文存在待核验项，请直接查看原视频。\n");
        }
        result.append("\n## 建议\n");
        suggestions.forEach(item -> result.append("- ").append(item).append('\n'));
        // 模式化段落追加在通用结构之后;GENERAL 无 sections,此循环不产生任何输出。
        for (Section section : sections) {
            result.append("\n## ").append(section.title()).append('\n');
            section.items().forEach(item -> result.append("- ").append(item).append('\n'));
        }
        return result.toString();
    }

    private static String formatTime(long timestampMs) {
        long seconds = timestampMs / 1000;
        return String.format("%02d:%02d", seconds / 60, seconds % 60);
    }
}
