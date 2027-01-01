package com.example.server.service;

import com.example.server.dto.AnalysisResult;
import com.example.server.dto.VideoContext;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EvidenceVerificationServiceTest {

    private final EvidenceVerificationService service = new EvidenceVerificationService();
    private final VideoContext context = new VideoContext(
            "lesson.mp4",
            "总结课程",
            List.of(new VideoContext.VideoSegment(
                    120_000,
                    180_000,
                    "接下来讲解二叉树的前序遍历",
                    List.of("前序遍历：根节点、左子树、右子树"),
                    List.of("frame_000125.jpg"))));

    @Test
    void acceptsVerbatimEvidenceAtTheDeclaredTimestamp() {
        AnalysisResult.Evidence evidence = new AnalysisResult.Evidence(
                125_000, "OCR", "根节点、左子树、右子树", "前序遍历顺序");

        assertTrue(service.supported(context, evidence));
        assertTrue(service.supportsClaim(context, "前序遍历顺序", evidence));
    }

    @Test
    void rejectsChangedNumbersAndQuotesStitchedAcrossFrames() {
        assertFalse(EvidenceVerificationService.textMatches("15元", "1.5元"));
        assertFalse(EvidenceVerificationService.textMatches("5度", "温度−5度"));
        assertFalse(EvidenceVerificationService.textMatches("10", "增长10%"));
        assertFalse(EvidenceVerificationService.textMatches("5元", "25元"));
        assertTrue(EvidenceVerificationService.textMatches("１．５％", "增长1.5%。"));
        var frames = new VideoContext("local", "金额", List.of(new VideoContext.VideoSegment(
                0, 1000, "售价", List.of("15", "元"), List.of())));
        assertFalse(service.supported(frames, new AnalysisResult.Evidence(0, "OCR", "15元", "")));
        assertFalse(service.supported(frames, new AnalysisResult.Evidence(0, "ASR+OCR", "售价15", "")));
        assertFalse(service.supported(frames, new AnalysisResult.Evidence(0, "NOT_ASR", "售价", "")));
    }

    @Test
    void rejectsTextThatOnlyLooksSimilarToTheSource() {
        AnalysisResult.Evidence evidence = new AnalysisResult.Evidence(
                125_000, "OCR", "根节点左子树不存在，因此应跳过", "前序遍历顺序");

        assertFalse(service.supported(context, evidence));
    }

    @Test
    void preservesNumericSeparatorsForQuoteMatchingAndClaimBinding() {
        var numbers = new VideoContext("local", "核对数字", List.of(new VideoContext.VideoSegment(
                0, 1000, "比例1/2；开始时间1:30；日期2026-12-28—2026-12-30；顺序7 8。", List.of(), List.of())));
        var quote = new AnalysisResult.Evidence(0, "ASR", "开始时间１：３０", "开始时间1:30");
        assertTrue(service.supported(numbers, quote));
        assertTrue(service.supportsClaim(numbers, "开始时间1 : 30", quote));
        assertFalse(service.supportsClaim(numbers, "开始时间130", quote));
        for (String invalid : List.of("比例12", "开始时间130", "30", "日期2026122820261230", "顺序78", "2026-12-28")) {
            assertFalse(service.supported(numbers, new AnalysisResult.Evidence(0, "ASR", invalid, invalid)), invalid);
        }
    }

    @Test
    void acceptsAnExplicitZeroInLegacyReportsAndRejectsInventedZeroFromJsonCoercion() throws Exception {
        var json = new ObjectMapper();
        var oldReport = json.readValue("""
                {"title":"旧报告","evidence":[{"timestampMs":0,"source":"ASR","content":"原始引文"}]}
                """, AnalysisResult.class);
        assertEquals(new AnalysisResult.Evidence(0, "ASR", "原始引文", ""), oldReport.evidence().getFirst());
        assertEquals(oldReport, json.readValue(json.writeValueAsBytes(oldReport), AnalysisResult.class));
        for (String timestamp : List.of("", "\"timestampMs\":null,", "\"timestampMs\":0.4,",
                "\"timestampMs\":0.0,", "\"timestampMs\":\"0\",", "\"timestampMs\":true,",
                "\"timestampMs\":9223372036854775808,", "\"timestampMs\":-1,")) {
            String invalid = "{\"evidence\":[{" + timestamp + "\"source\":\"ASR\",\"content\":\"原始引文\"}]}";
            assertThrows(JsonMappingException.class, () -> json.readValue(invalid, AnalysisResult.class), timestamp);
        }
    }
}
