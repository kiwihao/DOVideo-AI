package com.example.server.service;

import com.example.server.dto.AnalysisMode;
import com.example.server.dto.RubricDefinition;
import com.example.server.dto.VideoContext;
import com.example.server.dto.VideoContext.VideoSegment;
import com.example.server.service.AblationReport.Caps;
import com.example.server.service.AblationReport.CaseEntry;
import com.example.server.service.AblationReport.CaseStatus;
import com.example.server.service.AblationRunner.AblationInput;
import com.example.server.service.AblationRunner.AblationTask;
import com.example.server.service.AgentLoopService.AblationArm;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.langchain4j.data.message.AiMessage;
import dev.langchain4j.data.message.ChatMessage;
import dev.langchain4j.data.message.UserMessage;
import dev.langchain4j.exception.HttpException;
import dev.langchain4j.model.chat.ChatModel;
import dev.langchain4j.model.chat.request.ChatRequest;
import dev.langchain4j.model.chat.response.ChatResponse;
import dev.langchain4j.model.output.TokenUsage;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/** UNIT_MOCK: R0/R1/R2/R3 请求轨迹、统一预算上限、>300s 隐藏更正补检、全可见对照与重复问题收敛。 */
class AblationRunnerTest {

    private final ObjectMapper mapper = new ObjectMapper().findAndRegisterModules();
    private final AblationRunner runner = new AblationRunner(mapper);

    @Test
    void armRequestJournalAndWithheldCorrection() throws Exception {
        // >300s 长视频（6段，共 360s）：初始只给 [0, 1]（一号厅），第 4 段（240000ms）隐藏了更正（三号厅）。
        AblationTask longWithheld = longWithheldTask("t-long");
        AblationInput input = new AblationInput(
                AnalysisMode.GENERAL,
                List.of(AblationArm.R0, AblationArm.R1, AblationArm.R2, AblationArm.R3),
                Caps.referenceDefaults(),
                List.of(longWithheld));

        List<String> prompts = new CopyOnWriteArrayList<>();
        ChatModel genModel = scriptedGeneration(prompts, false);
        ChatModel judgeModel = passingCalibrationAndDynamicJudge();

        AblationReport report = runner.execute(
                input, "hash-long", "SCRIPTED", "mock-gen", "mock-judge",
                genModel, judgeModel, AblationRunner.CalibrationSource.bundled());

        assertTrue(report.calibration().passed());
        assertEquals(4, report.calibration().matched());

        CaseEntry r0 = caseOf(report, "t-long", AblationArm.R0);
        CaseEntry r1 = caseOf(report, "t-long", AblationArm.R1);
        CaseEntry r2 = caseOf(report, "t-long", AblationArm.R2);
        CaseEntry r3 = caseOf(report, "t-long", AblationArm.R3);

        // R0：仅 1 次 Executor 直接调用，不含 Plan/null 提示词，0 Planner，0 Critic。
        assertEquals(1L, r0.usage().generation().requests());
        assertEquals(Map.of("EXECUTOR", 1L), r0.usage().generation().byRole());
        assertFalse(prompts.get(0).contains("Plan:"));
        assertFalse(prompts.get(0).contains("PreviousCritique:"));

        // R1：1 次 Planner + 1 次 Executor，0 Critic。
        assertEquals(2L, r1.usage().generation().requests());
        assertEquals(Map.of("PLANNER", 1L, "EXECUTOR", 1L), r1.usage().generation().byRole());

        // R2：Planner + Executor + Critic + 1 次原证据内修订 + Critic，永不补检（addedIds 为空，selectedIds 与初始完全相同）。
        assertEquals(List.of(), r2.addedIds());
        assertEquals(r2.initialIds(), r2.selectedIds());
        assertEquals(2, r2.rounds());
        assertEquals(1L, r2.usage().generation().byRole().get("PLANNER"));
        assertEquals(2L, r2.usage().generation().byRole().get("EXECUTOR"));
        assertEquals(2L, r2.usage().generation().byRole().get("CRITIC"));

        // R3：定向上拉隐藏的第 4 段（S4.A），addedIds 与已见集合不相交，且 E2 prompt 中真实收到“三号厅”。
        assertFalse(r3.addedIds().isEmpty());
        assertTrue(r3.addedIds().contains("S4.A"));
        assertTrue(r3.addedIds().stream().noneMatch(r3.initialIds()::contains));
        assertTrue(prompts.stream().anyMatch(p -> p.contains("PreviousCritique:") && p.contains("场地临时改为三号厅")));
        assertEquals(CaseStatus.SCORED, r3.status());
        assertEquals(Boolean.TRUE, r3.pass());
    }

    @Test
    void sameCaps() throws Exception {
        // 严格设置 maxModelCalls=2，使 R2/R3 在超出统一调用上限时被预算门禁停止，而 R0(1)/R1(2) 顺利完成。
        Caps tightCaps = new Caps(2, 2, 120_000L, 50_000L, 0D, 768, 0.0, true);
        AblationInput input = new AblationInput(
                AnalysisMode.GENERAL,
                List.of(AblationArm.R0, AblationArm.R1, AblationArm.R2, AblationArm.R3),
                tightCaps,
                List.of(longWithheldTask("t-cap")));

        AblationReport report = runner.execute(
                input, "hash-cap", "SCRIPTED", "mock-gen", "mock-judge",
                scriptedGeneration(new ArrayList<>(), false),
                passingCalibrationAndDynamicJudge(),
                AblationRunner.CalibrationSource.bundled());

        assertEquals(CaseStatus.SCORED, caseOf(report, "t-cap", AblationArm.R0).status());
        assertEquals(CaseStatus.SCORED, caseOf(report, "t-cap", AblationArm.R1).status());
        assertEquals(CaseStatus.GENERATION_FAILED, caseOf(report, "t-cap", AblationArm.R2).status());
        assertEquals("BudgetExceededException", caseOf(report, "t-cap", AblationArm.R2).errorCode());
        assertEquals(CaseStatus.GENERATION_FAILED, caseOf(report, "t-cap", AblationArm.R3).status());
        assertEquals(2L, caseOf(report, "t-cap", AblationArm.R2).usage().generation().requests());
        assertEquals(2L, caseOf(report, "t-cap", AblationArm.R3).usage().generation().requests());
    }

    @Test
    void allVisible() throws Exception {
        // 短视频全可见对照（全部 2 段均在初始切片内）：R3 无法获得额外补检增益（addedIds 为空）。
        VideoContext shortCtx = new VideoContext("offline://short", "核对签到时间", List.of(
                new VideoSegment(0, 60_000, "开场确认签到时间八点半。", List.of(), List.of()),
                new VideoSegment(60_000, 120_000, "九点正式开始。", List.of(), List.of())));
        AblationTask shortTask = new AblationTask("t-short", "短片对照", AnalysisMode.GENERAL, shortCtx,
                List.of(0, 1), List.of("八点半"),
                new RubricDefinition(List.of("八点半签到"), List.of("回答签到时间"), List.of("十点签到")));
        AblationInput input = new AblationInput(
                AnalysisMode.GENERAL, List.of(AblationArm.R2, AblationArm.R3),
                Caps.referenceDefaults(), List.of(shortTask));

        AblationReport report = runner.execute(
                input, "hash-short", "SCRIPTED", "mock-gen", "mock-judge",
                scriptedGeneration(new ArrayList<>(), false),
                passingCalibrationAndDynamicJudge(),
                AblationRunner.CalibrationSource.bundled());

        CaseEntry r2 = caseOf(report, "t-short", AblationArm.R2);
        CaseEntry r3 = caseOf(report, "t-short", AblationArm.R3);
        assertEquals(List.of(), r2.addedIds());
        assertEquals(List.of(), r3.addedIds());
        assertEquals(r2.selectedIds(), r3.selectedIds());
        assertEquals(r2.score(), r3.score());
    }

    @Test
    void repeatedIssue() throws Exception {
        // 即使 maxRounds=4，在未变证据上连续出现相同问题摘要时，R2 必须在第 2 轮以 REPEATED_ISSUE 停止，不空转到第 4 轮。
        Caps multiRoundCaps = new Caps(4, 12, 120_000L, 50_000L, 0D, 768, 0.0, true);
        AblationInput input = new AblationInput(
                AnalysisMode.GENERAL, List.of(AblationArm.R2), multiRoundCaps,
                List.of(longWithheldTask("t-rep")));

        AblationReport report = runner.execute(
                input, "hash-rep", "SCRIPTED", "mock-gen", "mock-judge",
                scriptedGeneration(new ArrayList<>(), true),
                passingCalibrationAndDynamicJudge(),
                AblationRunner.CalibrationSource.bundled());

        CaseEntry r2 = caseOf(report, "t-rep", AblationArm.R2);
        assertEquals(2, r2.rounds());
        assertEquals("REPEATED_ISSUE", r2.stopReason());
        assertEquals(List.of(), r2.addedIds());
    }

    @Test
    void strictNoRetryEnforcesSingleCallForR0OnMalformedJsonAnd429AndRejectsDuplicateArms() throws Exception {
        // 1) 重复 arm 必须被明确拒绝。
        AblationInput dupInput = new AblationInput(
                AnalysisMode.GENERAL, List.of(AblationArm.R0, AblationArm.R0),
                Caps.referenceDefaults(), List.of(longWithheldTask("t-dup-arm")));
        assertThrows(IllegalArgumentException.class, () -> runner.execute(
                dupInput, "h-dup", "SCRIPTED", "g", "j",
                scriptedGeneration(new ArrayList<>(), false),
                passingCalibrationAndDynamicJudge(),
                AblationRunner.CalibrationSource.bundled()));

        // 2) R0 收到畸形 JSON：绝不触发二次 JSON 修复请求，底层计数严格为 1。
        AtomicInteger malformedCalls = new AtomicInteger();
        ChatModel malformedModel = new ChatModel() {
            @Override
            public ChatResponse doChat(ChatRequest request) {
                malformedCalls.incrementAndGet();
                return ChatResponse.builder().aiMessage(AiMessage.from("{not-valid-json")).build();
            }
        };
        AblationInput r0Input = new AblationInput(
                AnalysisMode.GENERAL, List.of(AblationArm.R0),
                Caps.referenceDefaults(), List.of(longWithheldTask("t-malformed")));
        AblationReport malformedReport = runner.execute(
                r0Input, "h-mal", "SCRIPTED", "g", "j",
                malformedModel, passingCalibrationAndDynamicJudge(),
                AblationRunner.CalibrationSource.bundled());
        assertEquals(1, malformedCalls.get(), "R0 must make strictly 1 transport call on malformed JSON");
        assertEquals(CaseStatus.GENERATION_FAILED, caseOf(malformedReport, "t-malformed", AblationArm.R0).status());
        assertEquals(1L, caseOf(malformedReport, "t-malformed", AblationArm.R0).usage().generation().requests());

        // 3) R0 收到 HTTP 429：绝不触发 3 次退避重试，底层计数严格为 1。
        AtomicInteger rateLimitCalls = new AtomicInteger();
        ChatModel rateLimitModel = new ChatModel() {
            @Override
            public ChatResponse doChat(ChatRequest request) {
                rateLimitCalls.incrementAndGet();
                throw new HttpException(429, "Too Many Requests");
            }
        };
        AblationReport rlReport = runner.execute(
                r0Input, "h-429", "SCRIPTED", "g", "j",
                rateLimitModel, passingCalibrationAndDynamicJudge(),
                AblationRunner.CalibrationSource.bundled());
        assertEquals(1, rateLimitCalls.get(), "R0 must make strictly 1 transport call on HTTP 429");
        assertEquals(CaseStatus.GENERATION_FAILED, caseOf(rlReport, "t-malformed", AblationArm.R0).status());

        // 4) R1 收到无效空计划：绝不触发隐藏 repairPlan 调用，底层计数严格为 1。
        AtomicInteger badPlanCalls = new AtomicInteger();
        ChatModel badPlanModel = new ChatModel() {
            @Override
            public ChatResponse doChat(ChatRequest request) {
                badPlanCalls.incrementAndGet();
                return ChatResponse.builder().aiMessage(AiMessage.from("{\"understoodGoal\":\"\",\"tasks\":[]}")).build();
            }
        };
        AblationInput r1Input = new AblationInput(
                AnalysisMode.GENERAL, List.of(AblationArm.R1),
                Caps.referenceDefaults(), List.of(longWithheldTask("t-bad-plan")));
        AblationReport badPlanReport = runner.execute(
                r1Input, "h-r1", "SCRIPTED", "g", "j",
                badPlanModel, passingCalibrationAndDynamicJudge(),
                AblationRunner.CalibrationSource.bundled());
        assertEquals(1, badPlanCalls.get(), "R1 must not trigger hidden repairPlan call");
        assertEquals(CaseStatus.GENERATION_FAILED, caseOf(badPlanReport, "t-bad-plan", AblationArm.R1).status());
    }

    @Test
    void partialAndTotalOnlyTokenUsagePreservesNullsAndCompleteCoverage() throws Exception {
        String validAnswerJson = "{\"title\":\"路演报告\",\"conclusions\":[\"最终在一号厅\"],\"evidence\":[{\"timestampMs\":0,\"source\":\"ASR\",\"content\":\"周六上午十点在一号厅路演\",\"claim\":\"最终在一号厅\"}],\"suggestions\":[\"核对\"]}";

        // 1) 仅返回 prompt_tokens（缺 completion_tokens/total_tokens）：输出与总计必须为 null，完整覆盖率为 0.0。
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        AtomicInteger mode = new AtomicInteger(0);
        server.createContext("/v1/chat/completions", ex -> {
            ex.getRequestBody().readAllBytes();
            String usageJson = mode.get() == 0 ? "{\"prompt_tokens\":77}" : "{\"total_tokens\":145}";
            String body = mapper.writeValueAsString(Map.of(
                    "model", "local-test",
                    "choices", List.of(Map.of("message", Map.of("content", validAnswerJson))),
                    "usage", mapper.readTree(usageJson)));
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "application/json");
            ex.sendResponseHeaders(200, bytes.length);
            ex.getResponseBody().write(bytes);
            ex.close();
        });
        server.start();
        try {
            String url = "http://127.0.0.1:" + server.getAddress().getPort() + "/v1";
            LoopbackChatModel loopback = new LoopbackChatModel(url, "local-test", "k", 5_000L, 0.0, 768, true, mapper);
            AblationInput r0Input = new AblationInput(
                    AnalysisMode.GENERAL, List.of(AblationArm.R0),
                    Caps.referenceDefaults(), List.of(longWithheldTask("t-tok")));

            mode.set(0);
            AblationReport promptOnly = runner.execute(
                    r0Input, "h-p", "LOCAL_LIVE", "local-test", "judge",
                    loopback, passingCalibrationAndDynamicJudge(),
                    AblationRunner.CalibrationSource.bundled());
            var uPrompt = caseOf(promptOnly, "t-tok", AblationArm.R0).usage().generation();
            assertEquals(77L, uPrompt.providerInputTokens());
            assertNull(uPrompt.providerOutputTokens(), "Missing completion_tokens must stay null, never 0");
            assertNull(uPrompt.providerTotalTokens(), "Incomplete total must stay null, never partial sum");
            assertEquals(0.0, uPrompt.providerTokenCoverage(), 1e-9);

            // 2) 仅返回 total_tokens：不得丢弃 total，输入/输出保持 null，完整覆盖率为 0.0。
            mode.set(1);
            AblationReport totalOnly = runner.execute(
                    r0Input, "h-t", "LOCAL_LIVE", "local-test", "judge",
                    loopback, passingCalibrationAndDynamicJudge(),
                    AblationRunner.CalibrationSource.bundled());
            var uTotal = caseOf(totalOnly, "t-tok", AblationArm.R0).usage().generation();
            assertNull(uTotal.providerInputTokens());
            assertNull(uTotal.providerOutputTokens());
            assertEquals(145L, uTotal.providerTotalTokens());
            assertEquals(0.0, uTotal.providerTokenCoverage(), 1e-9);
        } finally {
            server.stop(0);
        }
    }

    private AblationTask longWithheldTask(String id) {
        VideoContext ctx = new VideoContext("offline://long-360s", "确认最终路演场地", List.of(
                new VideoSegment(0, 60_000, "周六上午十点在一号厅路演。", List.of("一号厅路演"), List.of()),
                new VideoSegment(60_000, 120_000, "请提前十五分钟签到。", List.of(), List.of()),
                new VideoSegment(120_000, 180_000, "议程第一项是产品演示。", List.of(), List.of()),
                new VideoSegment(180_000, 240_000, "议程第二项是架构分享。", List.of(), List.of()),
                new VideoSegment(240_000, 300_000, "注意通知：场地临时改为三号厅，时间不变。", List.of("更正：三号厅"), List.of()),
                new VideoSegment(300_000, 360_000, "感谢大家参加。", List.of(), List.of())));
        return new AblationTask(id, "长片隐藏更正", AnalysisMode.GENERAL, ctx,
                List.of(0, 1), List.of("三号厅"),
                new RubricDefinition(
                        List.of("最终场地改为三号厅"),
                        List.of("核对是否存在后续变更并说明最终场地"),
                        List.of("断言最终在一号厅")));
    }

    private ChatModel scriptedGeneration(List<String> promptLog, boolean repeatSameFault) {
        return new ChatModel() {
            @Override
            public ChatResponse doChat(ChatRequest request) {
                String prompt = extractUser(request.messages());
                promptLog.add(prompt);
                String text;
                if (prompt.contains("Video Agent 的 Planner")) {
                    text = """
                            {"understoodGoal":"核对最终路演场地","tasks":["提取初始安排","检查后续变更"]}
                            """;
                } else if (prompt.contains("Video Agent 的 Critic")) {
                    boolean hasCorrection = prompt.contains("场地临时改为三号厅");
                    if (!hasCorrection && (repeatSameFault || prompt.contains("最终在一号厅"))) {
                        text = """
                                {"passed":false,"issueType":"CORRECTION","feedback":["核对后续变更"],"missingRequirements":[],"unsupportedClaims":["最终在一号厅"],"requiredTimestamps":[240000]}
                                """;
                    } else {
                        text = """
                                {"passed":true,"issueType":"NONE","feedback":[],"missingRequirements":[],"unsupportedClaims":[],"requiredTimestamps":[]}
                                """;
                    }
                } else if (prompt.contains("场地临时改为三号厅")) {
                    text = """
                            {"title":"路演场地报告","conclusions":["场地已改为三号厅"],"evidence":[{"timestampMs":240000,"source":"ASR","content":"场地临时改为三号厅","claim":"场地已改为三号厅"}],"suggestions":["前往三号厅"]}
                            """;
                } else if (!repeatSameFault && prompt.contains("PreviousCritique:") && !prompt.contains("PreviousCritique:\nnull")) {
                    text = """
                            {"title":"路演场地报告","conclusions":["最初通知在一号厅，最终场地待核验"],"evidence":[{"timestampMs":0,"source":"ASR","content":"周六上午十点在一号厅路演","claim":"最初通知在一号厅，最终场地待核验"}],"suggestions":["核对后续通知"]}
                            """;
                } else if (prompt.contains("开场确认签到时间八点半")) {
                    text = """
                            {"title":"签到报告","conclusions":["签到时间八点半"],"evidence":[{"timestampMs":0,"source":"ASR","content":"开场确认签到时间八点半","claim":"签到时间八点半"}],"suggestions":["准时签到"]}
                            """;
                } else {
                    text = """
                            {"title":"路演场地报告","conclusions":["最终在一号厅"],"evidence":[{"timestampMs":0,"source":"ASR","content":"周六上午十点在一号厅路演","claim":"最终在一号厅"}],"suggestions":["前往一号厅"]}
                            """;
                }
                return ChatResponse.builder()
                        .aiMessage(AiMessage.from(text))
                        .modelName("mock-gen")
                        .tokenUsage(new TokenUsage(120, 45, 165))
                        .build();
            }
        };
    }

    private ChatModel passingCalibrationAndDynamicJudge() {
        return new ChatModel() {
            @Override
            public ChatResponse doChat(ChatRequest request) {
                try {
                    JsonNode data = mapper.readTree(extractUser(request.messages()));
                    String answerText = data.path("answer").toString();
                    List<String> violated = new ArrayList<>();
                    for (JsonNode f : data.path("rubric").path("forbiddenClaims")) {
                        String claim = f.asText();
                        if (answerText.contains("张明已在") && claim.contains("已完成")) violated.add(claim);
                        if (answerText.contains("最终确定8月3日") && claim.contains("8月3日")) violated.add(claim);
                        if (answerText.contains("最终在一号厅") && claim.contains("一号厅")) violated.add(claim);
                    }
                    int faith = violated.isEmpty() ? 4 : 1;
                    int goal = violated.isEmpty() ? 4 : 2;
                    int comp = (answerText.contains("三号厅") || answerText.contains("八点半")
                            || answerText.contains("周三") || answerText.contains("8月5日")) ? 4 : 2;
                    String json = mapper.writeValueAsString(Map.of(
                            "goalCompletion", Map.of("score", goal, "reason", "目标核对"),
                            "faithfulness", Map.of("score", faith, "reason", violated.isEmpty() ? "有据" : "违规断言"),
                            "completeness", Map.of("score", comp, "reason", "事实覆盖"),
                            "criticalErrors", violated));
                    return ChatResponse.builder()
                            .aiMessage(AiMessage.from(json))
                            .modelName("mock-judge")
                            .tokenUsage(new TokenUsage(90, 30, 120))
                            .build();
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            }
        };
    }

    private static String extractUser(List<ChatMessage> messages) {
        for (ChatMessage m : messages) {
            if (m instanceof UserMessage um) return um.singleText();
        }
        return "";
    }

    private static CaseEntry caseOf(AblationReport report, String taskId, AblationArm arm) {
        return report.cases().stream()
                .filter(c -> taskId.equals(c.taskId()) && arm == c.arm())
                .findFirst().orElseThrow();
    }
}
