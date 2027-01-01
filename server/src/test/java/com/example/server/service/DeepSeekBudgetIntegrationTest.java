package com.example.server.service;

import com.example.server.config.ThreadPoolConfig;
import com.example.server.dto.AgentState;
import com.example.server.dto.AnalysisResult;
import com.example.server.dto.VideoContext;
import com.example.server.utils.DeepSeekUtils;
import com.example.server.utils.EmbeddingUtils;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.langchain4j.data.message.AiMessage;
import dev.langchain4j.data.message.SystemMessage;
import dev.langchain4j.data.message.UserMessage;
import dev.langchain4j.exception.RetriableException;
import dev.langchain4j.model.chat.ChatModel;
import dev.langchain4j.model.chat.response.ChatResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.test.util.ReflectionTestUtils;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class DeepSeekBudgetIntegrationTest {
    private final ObjectMapper json = new ObjectMapper();
    private final AgentTelemetry telemetry = new AgentTelemetry(null, json);
    private final ThreadPoolTaskExecutor executor = new ThreadPoolConfig().modelCallExecutor();
    private final ChatModel provider = mock(ChatModel.class);
    private final DeepSeekUtils model = new DeepSeekUtils("test", "http://127.0.0.1", "test", 3,
            1_000_000, 1_000_000, 0, telemetry, json, executor);
    private final VideoContext.VideoSegment head = segment(4000);
    private final VideoContext shortVideo = new VideoContext("fixture", "核验事实", List.of(head));

    DeepSeekBudgetIntegrationTest() {
        ReflectionTestUtils.setField(model, "chatModel", provider);
    }

    @AfterEach
    void stopExecutor() {
        executor.shutdown();
    }

    @Test
    void preventsJsonRepairWhenFirstReplyReachesTokenThreshold() {
        when(provider.chat(any(SystemMessage.class), any(UserMessage.class))).thenReturn(reply("不是 JSON"));
        assertThrows(AgentLoopService.BudgetExceededException.class,
                () -> run(shortVideo, contexts(null, null), 1, 0));
        verify(provider, times(1)).chat(any(SystemMessage.class), any(UserMessage.class));
        assertEquals(1L, telemetry.currentModelUsage().calls());
        assertTrue(telemetry.currentUsage().estimatedTokens() > 1);
        assertTrue(telemetry.latest(-1L, shortVideo.userGoal()).get("decisions").toString().contains("BUDGET_EXHAUSTED"));
    }

    @Test
    void chargesDispatchedFailureAndPreventsProviderRetryAtCostThreshold() {
        when(provider.chat(any(SystemMessage.class), any(UserMessage.class)))
                .thenThrow(new RetriableException("模拟可重试故障"));
        assertThrows(AgentLoopService.BudgetExceededException.class,
                () -> run(shortVideo, contexts(null, null), Long.MAX_VALUE, 1));
        verify(provider, times(1)).chat(any(SystemMessage.class), any(UserMessage.class));
        assertEquals(1L, telemetry.currentModelUsage().failedCalls());
        assertTrue(telemetry.currentUsage().estimatedCost() > 1);
    }

    @Test
    void stopsAfterOneChunkInsteadOfFallingBackToASecondSummaryOrRetrieval() {
        var longVideo = new VideoContext("fixture", "核验事实", List.of(head, segment(350000)));
        var embeddings = mock(EmbeddingUtils.class);
        var chunks = new VideoChunkingService(model, embeddings, telemetry);
        var retrieval = mock(VideoEvidenceRetrievalService.class);
        when(provider.chat(any(SystemMessage.class), any(UserMessage.class)))
                .thenReturn(reply("{\"segmentSummary\":\"摘要\",\"keywords\":[]}"));
        assertThrows(AgentLoopService.BudgetExceededException.class,
                () -> run(longVideo, contexts(chunks, retrieval), 1, 0));
        verify(provider, times(1)).chat(any(SystemMessage.class), any(UserMessage.class));
        verifyNoInteractions(retrieval);
        assertEquals(1L, telemetry.currentModelUsage().calls());
    }

    @Test
    void retrievalFallbackDoesNotSwallowTheBudgetException() {
        var planning = mock(DeepSeekUtils.class);
        var embeddings = mock(EmbeddingUtils.class);
        var service = new VideoEvidenceRetrievalService(planning, embeddings, null, telemetry);
        when(planning.planRetrieval(any())).thenThrow(new IllegalStateException(
                new AgentLoopService.BudgetExceededException("耗尽估算用量")));
        var chunk = new com.example.server.dto.VideoChunk(0, 60000, "摘要", List.of(), List.of(head), List.of());
        assertThrows(AgentLoopService.BudgetExceededException.class,
                () -> service.retrieve(null, "核验事实", List.of(chunk)));
        verifyNoInteractions(embeddings);
    }

    @Test
    void executorAndCriticUseRealEvidenceFieldsWithoutTemplateTimestamps() {
        var prompts = new ArrayList<String>();
        when(provider.chat(any(SystemMessage.class), any(UserMessage.class))).thenAnswer(call -> {
            String prompt = call.getArgument(1, UserMessage.class).singleText();
            prompts.add(prompt);
            return reply("{}");
        });
        var plan = new AgentState.AgentPlan("目标", List.of("核验"));
        model.execute(shortVideo, plan, null);
        model.critique(shortVideo, plan, new AnalysisResult("报告", List.of(), List.of(), List.of(), List.of()));
        assertEquals(2, prompts.size());
        assertTrue(prompts.getFirst().contains("复制包含引文的实际 VideoContext 片段的 startMs"));
        assertTrue(prompts.getFirst().contains("逐字复制一段短引文"));
        assertTrue(prompts.getFirst().contains("不拼接两种来源或不同片段"));
        assertTrue(prompts.getFirst().contains("从 conclusions 中逐字复制"));
        assertTrue(prompts.getLast().contains("值必须来自 VideoContext"));
        for (String prompt : prompts) {
            assertFalse(prompt.contains("120000"));
            assertTrue(prompt.contains("\"startMs\":4000"));
        }
    }

    @Test
    void criticWrapsOnlyScalarTextFieldsWithoutRepairing() {
        var response = """
                {"passed":false,"issueType":"CITATION","feedback":"  核对来源  ",
                 "missingRequirements":"","unsupportedClaims":"会议已改期","requiredTimestamps":[4000]}
                """;
        when(provider.chat(any(SystemMessage.class), any(UserMessage.class))).thenReturn(reply(response));
        var critique = critique();
        assertFalse(critique.passed());
        assertEquals("CITATION", critique.issueType());
        assertEquals(List.of("  核对来源  "), critique.feedback());
        assertEquals(List.of(), critique.missingRequirements());
        assertEquals(List.of("会议已改期"), critique.unsupportedClaims());
        assertEquals(List.of(4000L), critique.requiredTimestamps());
        verify(provider, times(1)).chat(any(SystemMessage.class), any(UserMessage.class));
    }

    @Test
    void criticStillRejectsNestedTextListsAndScalarTimestamps() {
        for (String malformed : List.of("\"feedback\":[[\"嵌套\"]]", "\"unsupportedClaims\":{\"text\":\"嵌套\"}",
                "\"requiredTimestamps\":4000")) {
            when(provider.chat(any(SystemMessage.class), any(UserMessage.class)))
                    .thenReturn(reply("{\"passed\":false," + malformed + "}"));
            assertThrows(IllegalStateException.class, this::critique);
            verify(provider, times(2)).chat(any(SystemMessage.class), any(UserMessage.class));
            clearInvocations(provider);
        }
    }

    @Test
    @EnabledIfSystemProperty(named = "p0.criticReplayPath", matches = ".+")
    void recordedDevCriticResponsesEachParseInOneCall() throws Exception {
        Path path = Path.of(System.getProperty("p0.criticReplayPath"));
        var capture = json.readTree(path.toFile());
        int replays = 0;
        for (var attempt : capture.path("attempts")) {
            if (!"CRITIC".equals(attempt.path("stage").asText())) continue;
            String recorded = attempt.required("output").textValue();
            var original = json.readTree(recorded);
            assertTrue(original.path("feedback").isTextual());
            assertTrue(original.path("missingRequirements").isTextual());
            when(provider.chat(any(SystemMessage.class), any(UserMessage.class))).thenReturn(reply(recorded));
            var critique = critique();
            assertFalse(critique.passed());
            assertEquals("CITATION", critique.issueType());
            assertEquals(List.of(original.get("feedback").textValue()), critique.feedback());
            assertEquals(List.of(original.get("missingRequirements").textValue()), critique.missingRequirements());
            verify(provider, times(1)).chat(any(SystemMessage.class), any(UserMessage.class));
            clearInvocations(provider);
            replays++;
        }
        assertEquals(2, replays);
    }

    private AgentState.CriticResult critique() {
        var plan = new AgentState.AgentPlan("目标", List.of("核验"));
        var draft = new AnalysisResult("报告", List.of(), List.of(), List.of(), List.of());
        return model.critique(shortVideo, plan, draft);
    }

    private AgentState run(VideoContext video, LongVideoContextService contexts, long tokens, double cost) {
        telemetry.start(-1L, video.userGoal());
        return new AgentLoopService(model, contexts, null, telemetry, new EvidenceVerificationService(),
                null, 2, 5000, tokens, cost).run(video);
    }

    private LongVideoContextService contexts(VideoChunkingService chunks, VideoEvidenceRetrievalService retrieval) {
        return new LongVideoContextService(telemetry, null, chunks, retrieval);
    }

    private static VideoContext.VideoSegment segment(long startMs) {
        return new VideoContext.VideoSegment(startMs, startMs + 1000, "模拟视频中的证据", List.of(), List.of());
    }

    private static ChatResponse reply(String text) {
        return ChatResponse.builder().aiMessage(AiMessage.from(text)).build();
    }
}
