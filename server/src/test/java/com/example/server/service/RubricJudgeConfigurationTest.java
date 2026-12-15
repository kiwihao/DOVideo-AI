package com.example.server.service;

import com.example.server.dto.AnalysisMode;
import com.example.server.dto.AnalysisResult;
import com.example.server.dto.RubricDefinition;
import com.example.server.dto.VideoContext;
import com.example.server.service.mode.ModeRegistry;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

class RubricJudgeConfigurationTest {
    private final ObjectMapper mapper = new ObjectMapper();
    private final ApplicationContextRunner spring = new ApplicationContextRunner()
            .withInitializer(new ConfigDataApplicationContextInitializer())
            .withUserConfiguration(RubricJudgeService.class, OfflineAgentEvaluationRunner.class,
                    RubricEvaluationService.class, ModeRegistry.class)
            .withBean(ObjectMapper.class, () -> mapper)
            .withBean(AgentTelemetry.class, () -> mock(AgentTelemetry.class))
            .withBean(AgentLoopService.class, () -> mock(AgentLoopService.class))
            .withBean(AgentEvaluationService.class, () -> mock(AgentEvaluationService.class))
            .withPropertyValues("ai.deepseek.api-key=generator-test-key", "ai.deepseek.model=generator",
                    "ai.deepseek.base-url=http://127.0.0.1:1/v1");

    @Test
    void disabledSkipsJudgeAndBatch() {
        spring.withPropertyValues("agent.evaluation.enabled=false").run(context -> {
            assertNull(context.getStartupFailure());
            assertFalse(context.containsBean("rubricJudgeModel"));
            assertTrue(context.getBeansOfType(OfflineAgentEvaluationRunner.class).isEmpty());
        });
    }

    @Test
    void independentEndpointUsesItsOwnKeyAndModel() throws Exception {
        AtomicReference<String> auth = new AtomicReference<>();
        AtomicReference<String> body = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/chat/completions", exchange -> {
            auth.set(exchange.getRequestHeaders().getFirst("Authorization"));
            body.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            String judgment = """
                    {"goalCompletion":{"score":4,"reason":"完成"},"faithfulness":{"score":4,"reason":"准确"},
                     "completeness":{"score":4,"reason":"完整"},"criticalErrors":[]}
                    """;
            String response = """
                    {"id":"mock","object":"chat.completion","created":1,"model":"local-judge",
                     "choices":[{"index":0,"message":{"role":"assistant","content":%s},"finish_reason":"stop"}]}
                    """.formatted(mapper.writeValueAsString(judgment));
            byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        server.start();
        try {
            spring.withPropertyValues("agent.evaluation.enabled=true",
                    "JUDGE_BASE_URL=http://127.0.0.1:" + server.getAddress().getPort() + "/v1",
                    "JUDGE_API_KEY=judge-test-key", "JUDGE_MODEL=local-judge").run(context -> {
                assertNull(context.getStartupFailure());
                assertNotNull(context.getBean(OfflineAgentEvaluationRunner.class));
                var judge = context.getBean(RubricJudgeService.class);
                var result = judge.judge(new VideoContext("offline://test", "摘要", List.of()),
                        new AnalysisResult("标题", List.of("回答"), List.of(), List.of(), List.of()),
                        new ModeRegistry().of(AnalysisMode.GENERAL),
                        new RubricDefinition(List.of("事实"), List.of("要求"), List.of()));
                assertEquals(4, result.faithfulness().score());
                assertEquals("Bearer judge-test-key", auth.get());
                assertEquals("local-judge", mapper.readTree(body.get()).path("model").asText());
            });
        } finally {
            server.stop(0);
        }
    }

    @Test
    void neverForwardsGenerationKeyToDifferentEndpoint() {
        assertThrows(IllegalArgumentException.class, () -> RubricJudgeService.rubricJudgeModel(
                "judge", "http://127.0.0.1:2", "", "http://127.0.0.1:1", "generator-test-key", 60));
    }
}
