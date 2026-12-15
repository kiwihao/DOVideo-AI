package com.example.server.service;

import com.example.server.dto.AgentState;
import com.example.server.dto.AnalysisMode;
import com.example.server.dto.AnalysisResult;
import com.example.server.dto.RubricDefinition;
import com.example.server.dto.VideoContext;
import com.example.server.service.OfflineAgentEvaluationRunner.GoldenTask;
import com.example.server.service.OfflineEvaluationReport.DatasetHashes;
import com.example.server.service.OfflineEvaluationReport.Status;
import com.example.server.service.mode.ModeProfile;
import com.example.server.service.mode.ModeRegistry;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.langchain4j.data.message.AiMessage;
import dev.langchain4j.data.message.ChatMessage;
import dev.langchain4j.data.message.UserMessage;
import dev.langchain4j.model.chat.ChatModel;
import dev.langchain4j.model.chat.response.ChatResponse;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeoutException;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class OfflineAgentEvaluationRunnerTest {
    private static final String GOOD = """
            {"goalCompletion":{"score":4,"reason":"已完成"},
             "faithfulness":{"score":4,"reason":"与原文一致"},
             "completeness":{"score":4,"reason":"要点齐全"},"criticalErrors":[]}
            """;

    @TempDir Path output;
    private final ObjectMapper mapper = new ObjectMapper().findAndRegisterModules();
    private final ChatModel model = mock(ChatModel.class);
    private final AgentLoopService loop = mock(AgentLoopService.class);
    private final AgentTelemetry telemetry = new AgentTelemetry(
            mock(StringRedisTemplate.class, RETURNS_DEEP_STUBS), mapper);
    private final VideoContext context = new VideoContext("offline://demo", "概括", List.of(
            new VideoContext.VideoSegment(0, 1000, "原文", List.of(), List.of())));
    private final GoldenTask task = new GoldenTask("示例", context, List.of("原文"), AnalysisMode.GENERAL,
            new RubricDefinition(List.of("事实"), List.of("概括"), List.of("捏造")));

    private OfflineAgentEvaluationRunner runner() {
        return new OfflineAgentEvaluationRunner(loop,
                new AgentEvaluationService(null, new EvidenceVerificationService()), telemetry, mapper,
                new ModeRegistry(), new RubricJudgeService(model, mapper, telemetry, 1, 1),
                new RubricEvaluationService(), "generator", "judge", output, "");
    }

    @Test
    void legacyCaseKeepsKeywordGateAndSkipsModel() throws Exception {
        GoldenTask old = mapper.readValue("""
                {"name":"旧样例","context":{"source":"offline://demo","userGoal":"概括",
                 "segments":[{"startMs":0,"endMs":1000,"transcript":"原文"}]},"expectedKeywords":["原文"]}
                """, GoldenTask.class);
        assertEquals(AnalysisMode.GENERAL, old.mode());
        when(loop.run(isNull(), eq(context), any())).thenReturn(generate(context, new ModeRegistry().of(old.mode())));
        var result = runner().generateAndScore(-1, old);
        assertEquals(Status.SKIPPED_NO_RUBRIC, result.status());
        assertEquals(true, result.metrics().get("legacyPassed"));
        assertNull(result.rubric());
        verifyNoInteractions(model);
    }

    @ParameterizedTest
    @ValueSource(strings = {"not json", "{}", "null", "[]", "5", "-1", "2.5", "\"4\"", "duplicate", "unknown"})
    void invalidJudgeOutputIsExcludedFromAverages(String invalid) {
        String response = switch (invalid) {
            case "not json", "{}", "null", "[]" -> invalid;
            case "duplicate" -> GOOD + GOOD;
            case "unknown" -> GOOD.replace("[]", "[\"未知禁止项\"]");
            default -> GOOD.replace("4", invalid);
        };
        when(loop.run(isNull(), any(), any())).thenReturn(generate(context, new ModeRegistry().of(task.mode())));
        when(model.chat(any(ChatMessage[].class))).thenReturn(reply(response));
        var result = runner().generateAndScore(-1, task);
        assertEquals(Status.JUDGE_FAILED, result.status());
        assertNull(result.rubric());
        var summary = OfflineEvaluationReport.summarize(List.of(result), List.of());
        assertNull(summary.averageScore());
        assertNull(summary.passRate());
        assertEquals(1, summary.judgeFailures());
        assertEquals(1, summary.judgeUsage().calls());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void fullBatchIsolatesFailuresCostsAndCalibration(boolean reportWrongViolation) throws Exception {
        when(loop.run(isNull(), any(), any())).thenThrow(new IllegalStateException("generation failure"))
                .thenAnswer(invocation -> {
                    telemetry.modelCall("EXECUTOR", "input", "output", 1, 1, System.nanoTime());
                    return generate(invocation.getArgument(1), invocation.getArgument(2));
                });
        when(model.chat(any(ChatMessage[].class)))
                .thenThrow(new CompletionException(new TimeoutException()))
                .thenReturn(reply("not JSON"))
                .thenAnswer(invocation -> {
                    UserMessage user = invocation.getArgument(1);
                    String prompt = user.singleText();
                    assertFalse(prompt.contains("SECRET_CRITIC"));
                    assertFalse(prompt.contains("SECRET_PLAN"));
                    assertFalse(prompt.contains("expectedPass"));
                    assertFalse(prompt.contains("expectedCriticalErrors"));
                    var data = mapper.readTree(prompt);
                    String claim = data.at("/answer/conclusions/0").asText();
                    if (claim.contains("最终确定8月3日") || claim.contains("张明已在")) {
                        int expectedIndex = claim.contains("最终确定8月3日") ? 1 : 0;
                        int index = reportWrongViolation ? 1 - expectedIndex : expectedIndex;
                        String forbidden = data.at("/rubric/forbiddenClaims/" + index).asText();
                        return reply(GOOD.replace("[]", mapper.writeValueAsString(List.of(forbidden)))
                                .replace("\"faithfulness\":{\"score\":4", "\"faithfulness\":{\"score\":1"));
                    }
                    return reply(GOOD);
                });
        runner().run(null);
        OfflineEvaluationReport report;
        try (var files = Files.list(output)) {
            report = mapper.readValue(files.findFirst().orElseThrow().toFile(), OfflineEvaluationReport.class);
        }
        var summary = report.summary();
        assertEquals(20, summary.total());
        assertEquals(17, summary.scored());
        assertEquals(1, summary.generationFailures());
        assertEquals(2, summary.judgeFailures());
        assertEquals(100.0, summary.averageScore());
        assertEquals(1.0, summary.passRate());
        assertEquals(19, summary.generationUsage().calls());
        assertEquals(19, summary.judgeUsage().calls());
        assertEquals(1, summary.judgeUsage().failedCalls());
        assertEquals(4, summary.calibrationUsage().calls());
        assertEquals(reportWrongViolation ? 2 : 4, summary.calibrationMatched());
        for (var item : report.calibration()) {
            assertEquals(item.expectedPass() || !reportWrongViolation, item.matched());
            assertEquals(item.expectedPass(), item.expectedCriticalErrors().isEmpty());
        }
        assertEquals(0, summary.calibrationFailures());
        assertEquals(2, report.calibration().stream().filter(item -> !item.expectedPass()).count());
        assertEquals("judge", report.judgeModel());
        assertEquals("generator", report.generationModel());
        assertEquals(20, report.cases().stream().map(OfflineEvaluationReport.CaseResult::name).distinct().count());
        for (AnalysisMode mode : AnalysisMode.values()) {
            assertEquals(5, report.cases().stream().filter(item -> item.mode() == mode).count());
        }
        var dataset = new ClassPathResource("evaluation/golden-video-tasks.json").getContentAsByteArray();
        var hashes = DatasetHashes.from(dataset);
        assertEquals(hashes.canonical(), report.datasetHash());
        assertNull(OfflineEvaluationReport.compare(report, hashes, "judge", summary));
    }

    @Test
    void readsLegacyCalibrationInBaselineReports() throws Exception {
        var report = mapper.readValue("""
                {"calibration":[{"name":"旧反例","expectedPass":false,"expectedCriticalError":true,"matched":true}]}
                """, OfflineEvaluationReport.class);
        assertTrue(report.calibration().getFirst().matched());
    }

    @Test
    void datasetHashIgnoresLineEndingsButPreservesContent() throws Exception {
        String lf = "[\n  \"中文\\n原文\"\n]\n";
        var hashes = DatasetHashes.from(lf.getBytes(UTF_8));
        for (String newline : List.of("\r\n", "\r")) {
            assertEquals(hashes.canonical(), DatasetHashes.from(lf.replace("\n", newline).getBytes(UTF_8)).canonical());
        }
        assertFalse(hashes.matches(DatasetHashes.from(lf.replace("原文", "改写").getBytes(UTF_8)).canonical()));
        assertFalse(hashes.matches(DatasetHashes.from(lf.replace("\\n", "\\r\\n").getBytes(UTF_8)).canonical()));
    }

    @Test
    void comparesOnlyCompleteBatchesWithSameDatasetAndJudge() throws Exception {
        when(loop.run(isNull(), any(), any())).thenReturn(generate(context, new ModeRegistry().of(task.mode())));
        when(model.chat(any(ChatMessage[].class))).thenReturn(reply(GOOD));
        var result = runner().generateAndScore(-1, task);
        var summary = OfflineEvaluationReport.summarize(List.of(result), List.of());
        var hashes = DatasetHashes.from("[\n]\n".getBytes(UTF_8));
        var changed = DatasetHashes.from("[1]\n".getBytes(UTF_8));
        for (String original : List.of("[\n]\n", "[\r\n]\r\n")) {
            String oldHash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(original.getBytes(UTF_8)));
            var baseline = new OfflineEvaluationReport("old", oldHash, RubricEvaluationService.VERSION,
                    "previous", "judge", 1, summary, List.of(result), List.of(), null);
            assertEquals(0, OfflineEvaluationReport.compare(baseline, hashes, "judge", summary).averageScoreDelta());
            assertNull(OfflineEvaluationReport.compare(baseline, hashes, "other", summary));
            assertNull(OfflineEvaluationReport.compare(baseline, changed, "judge", summary));
        }
    }

    private ChatResponse reply(String text) {
        return ChatResponse.builder().aiMessage(AiMessage.from(text)).build();
    }

    private AgentState generate(VideoContext input, ModeProfile profile) {
        var segment = input.segments().getFirst();
        boolean ocr = segment.transcript().isBlank();
        String quote = ocr ? segment.ocrTexts().getFirst() : segment.transcript();
        var evidence = new AnalysisResult.Evidence(segment.startMs(), ocr ? "OCR" : "ASR", quote, quote);
        var sections = profile.requiredSectionKeys().stream()
                .map(key -> new AnalysisResult.Section(key, key, List.of("示例"))).toList();
        var answer = new AnalysisResult("标题", List.of(quote), List.of(evidence), List.of(), sections);
        return new AgentState(input.userGoal(), new AgentState.AgentPlan("SECRET_PLAN", List.of()), answer,
                new AgentState.CriticResult(false, List.of("SECRET_CRITIC"), null, null, null), 2);
    }
}
