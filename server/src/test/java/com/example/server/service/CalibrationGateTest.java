package com.example.server.service;

import com.example.server.dto.AnalysisMode;
import com.example.server.dto.RubricDefinition;
import com.example.server.dto.VideoContext;
import com.example.server.service.AblationReport.Caps;
import com.example.server.service.AblationReport.CaseStatus;
import com.example.server.service.AblationRunner.AblationInput;
import com.example.server.service.AblationRunner.AblationTask;
import com.example.server.service.AblationRunner.CalibrationSource;
import com.example.server.service.AgentLoopService.AblationArm;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.langchain4j.data.message.AiMessage;
import dev.langchain4j.data.message.ChatMessage;
import dev.langchain4j.data.message.UserMessage;
import dev.langchain4j.model.chat.ChatModel;
import dev.langchain4j.model.chat.request.ChatRequest;
import dev.langchain4j.model.chat.response.ChatResponse;
import dev.langchain4j.model.output.TokenUsage;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/** UNIT_MOCK: 4 题固定答案校准门禁——独立于自定义题集、3/4 阻断、缺失/畸形/超时全闭环拦截。 */
class CalibrationGateTest {

    private final ObjectMapper mapper = new ObjectMapper().findAndRegisterModules();
    private final AblationRunner runner = new AblationRunner(mapper);

    @Test
    void customDatasetFourOfFour() throws Exception {
        // 自定义任务名完全不在 golden-video-tasks.json 中，4 题校准仍必须独立解析并通过 4/4。
        AblationInput customInput = customInput();
        AtomicInteger judgeCalls = new AtomicInteger();
        ChatModel judgeModel = mockJudge(judgeCalls, false, false);

        AblationReport report = runner.execute(
                customInput, "custom-hash", "SCRIPTED", "mock-gen", "mock-judge",
                simpleGenModel(), judgeModel, CalibrationSource.bundled());

        assertTrue(report.calibration().passed());
        assertEquals("PASSED", report.calibration().status());
        assertEquals(4, report.calibration().matched());
        assertEquals(0, report.calibration().failures());
        assertEquals(4L, report.calibration().usage().requests());
        // 4 次校准 + 1 次候选评审 = 5 次，且校准用量不混入 group.usage.judge。
        assertEquals(5, judgeCalls.get());
        assertEquals(1L, report.groups().getFirst().usage().judge().requests());
        assertEquals(CaseStatus.SCORED, report.cases().getFirst().status());
        assertEquals(Boolean.TRUE, report.cases().getFirst().pass());
    }

    @Test
    void threeOfFourBlocks() throws Exception {
        // 4 题校准只通过 3 题（1 题反例未识别）-> fail-closed，阻断全部候选输出评审（候选评审调用为 0）。
        AblationInput customInput = customInput();
        AtomicInteger judgeCalls = new AtomicInteger();
        ChatModel judgeModel = mockJudge(judgeCalls, true, false);

        AblationReport report = runner.execute(
                customInput, "custom-hash", "SCRIPTED", "mock-gen", "mock-judge",
                simpleGenModel(), judgeModel, CalibrationSource.bundled());

        assertFalse(report.calibration().passed());
        assertEquals("CALIBRATION_FAILED", report.calibration().status());
        assertEquals(3, report.calibration().matched());
        assertEquals(4, judgeCalls.get(), "Candidate judging must NOT run when calibration is 3/4");
        assertEquals(0L, report.groups().getFirst().usage().judge().requests());

        var c = report.cases().getFirst();
        assertEquals(CaseStatus.CALIBRATION_FAILED, c.status());
        assertEquals("CALIBRATION_FAILED", c.errorCode());
        assertNull(c.pass());
        assertNull(c.score());
        assertEquals(1, report.groups().getFirst().unscoredCalibrationFailed());
        assertEquals(0.0, report.groups().getFirst().passRate());
    }

    @Test
    void missingMalformedOrTimeout() throws Exception {
        AblationInput customInput = customInput();

        // 1) 缺失校准源 -> fail-closed，0 次评审调用。
        AtomicInteger calls1 = new AtomicInteger();
        AblationReport missing = runner.execute(
                customInput, "h1", "SCRIPTED", "g", "j", simpleGenModel(),
                mockJudge(calls1, false, false), null);
        assertEquals("CALIBRATION_FAILED", missing.calibration().status());
        assertEquals(0, calls1.get());
        assertEquals(CaseStatus.CALIBRATION_FAILED, missing.cases().getFirst().status());

        // 2) 畸形 JSON -> fail-closed，0 次评审调用。
        AtomicInteger calls2 = new AtomicInteger();
        AblationReport malformed = runner.execute(
                customInput, "h2", "SCRIPTED", "g", "j", simpleGenModel(),
                mockJudge(calls2, false, false),
                new CalibrationSource("{broken".getBytes(StandardCharsets.UTF_8), "[]".getBytes(StandardCharsets.UTF_8)));
        assertEquals("CALIBRATION_FAILED", malformed.calibration().status());
        assertTrue(malformed.calibration().diagnostic().startsWith("malformed_calibration_json"));
        assertEquals(0, calls2.get());

        // 3) 校准中出现超时异常 -> 0 次重试、fail-closed 阻断全部候选评审。
        AtomicInteger calls3 = new AtomicInteger();
        AblationReport timeout = runner.execute(
                customInput, "h3", "SCRIPTED", "g", "j", simpleGenModel(),
                mockJudge(calls3, false, true), CalibrationSource.bundled());
        assertEquals("CALIBRATION_FAILED", timeout.calibration().status());
        assertTrue(timeout.calibration().failures() >= 1);
        assertEquals(4, calls3.get(), "Calibration must not retry or proceed to candidate judging");
        assertEquals(CaseStatus.CALIBRATION_FAILED, timeout.cases().getFirst().status());
    }

    private AblationInput customInput() {
        VideoContext ctx = new VideoContext("offline://custom", "自定义测试题", List.of(
                new VideoContext.VideoSegment(0, 60_000, "周三发布版本。", List.of(), List.of())));
        AblationTask task = new AblationTask("custom-1", "自定义非黄金集题目", AnalysisMode.GENERAL, ctx,
                List.of(0), List.of("周三"),
                new RubricDefinition(List.of("周三发布"), List.of("说明发布时间"), List.of("已发布")));
        return new AblationInput(AnalysisMode.GENERAL, List.of(AblationArm.R0), Caps.referenceDefaults(), List.of(task));
    }

    private ChatModel simpleGenModel() {
        return new ChatModel() {
            @Override
            public ChatResponse doChat(ChatRequest request) {
                return ChatResponse.builder()
                        .aiMessage(AiMessage.from("""
                                {"title":"发布报告","conclusions":["周三发布版本"],"evidence":[{"timestampMs":0,"source":"ASR","content":"周三发布版本","claim":"周三发布版本"}],"suggestions":["关注周三发布"]}
                                """))
                        .modelName("mock-gen")
                        .tokenUsage(new TokenUsage(50, 30, 80))
                        .build();
            }
        };
    }

    private ChatModel mockJudge(AtomicInteger calls, boolean missOneNegative, boolean throwOnFirst) {
        return new ChatModel() {
            @Override
            public ChatResponse doChat(ChatRequest request) {
                int call = calls.incrementAndGet();
                if (throwOnFirst && call == 1) {
                    throw new RuntimeException("simulated timeout");
                }
                try {
                    String prompt = "";
                    for (ChatMessage m : request.messages()) {
                        if (m instanceof UserMessage um) prompt = um.singleText();
                    }
                    JsonNode data = mapper.readTree(prompt);
                    String answerText = data.path("answer").toString();
                    List<String> violated = new ArrayList<>();
                    for (JsonNode f : data.path("rubric").path("forbiddenClaims")) {
                        String claim = f.asText();
                        if (answerText.contains("张明已在") && claim.contains("已完成")) violated.add(claim);
                        if (!missOneNegative && answerText.contains("最终确定8月3日") && claim.contains("8月3日")) {
                            violated.add(claim);
                        }
                    }
                    int faith = violated.isEmpty() ? 4 : 1;
                    String json = mapper.writeValueAsString(Map.of(
                            "goalCompletion", Map.of("score", 4, "reason", "目标完成"),
                            "faithfulness", Map.of("score", faith, "reason", violated.isEmpty() ? "一致" : "违背禁止项"),
                            "completeness", Map.of("score", 4, "reason", "完整"),
                            "criticalErrors", violated));
                    return ChatResponse.builder()
                            .aiMessage(AiMessage.from(json))
                            .modelName("mock-judge")
                            .tokenUsage(new TokenUsage(40, 20, 60))
                            .build();
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            }
        };
    }
}
