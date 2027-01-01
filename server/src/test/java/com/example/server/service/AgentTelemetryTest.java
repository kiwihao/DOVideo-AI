package com.example.server.service;

import com.example.server.dto.AnalysisMode;
import com.example.server.dto.AnalysisRunRecord;
import com.example.server.dto.AnalysisTaskMsg;
import com.example.server.dto.TaskStage;
import com.example.server.dto.VideoContext;
import com.example.server.repository.AgentCheckpointRepository;
import com.example.server.utils.DeepSeekUtils;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.langchain4j.data.message.AiMessage;
import dev.langchain4j.data.message.SystemMessage;
import dev.langchain4j.data.message.UserMessage;
import dev.langchain4j.model.chat.ChatModel;
import dev.langchain4j.model.chat.response.ChatResponse;
import org.junit.jupiter.api.Test;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class AgentTelemetryTest {
    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void cachePressurePreservesRunningAttemptUsageAndDropsItOnlyAfterClear() throws Exception {
        var telemetry = new AgentTelemetry(null, mapper);
        String traceId = telemetry.start(1L, "运行中的分析");
        telemetry.bind(traceId); // AiService binds the ID returned by start again on the same thread.
        telemetry.modelCall("EXECUTOR", "data", "result", 1, 2, System.nanoTime());
        var originalUsage = telemetry.currentUsage();

        try (var worker = Executors.newSingleThreadExecutor()) {
            worker.submit(() -> {
                for (long taskId = 2; taskId <= 505; taskId++) {
                    telemetry.start(taskId, "其他分析");
                    telemetry.clear();
                }
            }).get(10, TimeUnit.SECONDS);

            assertEquals(traceId, telemetry.latest(1L, "运行中的分析").get("traceId"));
            assertEquals(originalUsage, telemetry.currentUsage());
            telemetry.modelAttemptFailed("retry prompt", 1);
            assertEquals(2, telemetry.currentModelUsage().calls());
            assertTrue(telemetry.currentUsage().estimatedTokens() > originalUsage.estimatedTokens());
            assertTrue(telemetry.currentUsage().estimatedCost() > originalUsage.estimatedCost());

            telemetry.clear();
            worker.submit(() -> {
                telemetry.start(506L, "后来开始的分析");
                telemetry.clear();
            }).get(10, TimeUnit.SECONDS);
            assertTrue(telemetry.latest(1L, "运行中的分析").isEmpty());
        } finally {
            telemetry.clear();
        }
    }

    @Test
    void redisLossAndCumulativeUsage() {
        var db = new CheckpointContractTest.InMemoryCheckpointMapper();
        var checkpoints = new AgentCheckpointService(null, mapper, new AgentCheckpointRepository(null, mapper, db));
        AnalysisTaskMsg msg = new AnalysisTaskMsg(
                10L, AnalysisTaskMsg.START_ANALYSIS, "a".repeat(32), "多尝试追踪", AnalysisMode.GENERAL.name(), "m-trace", null);
        checkpoints.reserve(msg, null, System.currentTimeMillis() + 5_000L);

        // 模拟进程 1（无 Redis，直接写 DB 真源）：完成 PLANNER + EXECUTOR 后崩溃。
        var token1 = checkpoints.claim(msg, System.currentTimeMillis() + 5_000L).token();
        var telemetry1 = new AgentTelemetry(null, mapper, checkpoints);
        String traceId1 = telemetry1.openOrResume(token1);
        telemetry1.modelCall("PLANNER", "prompt1", "plan1", 1, 2, System.nanoTime());
        telemetry1.modelCall("EXECUTOR", "prompt2", "draft1", 1, 2, System.nanoTime());
        telemetry1.flushCurrent(token1, TaskStage.EXECUTOR_COMPLETED);
        telemetry1.clear();

        // 模拟进程 2（全新内存 + 无 Redis）：同一 messageId 接管后恢复同一 traceId 与累计用量。
        var token2 = checkpoints.claim(msg, System.currentTimeMillis() + 5_000L).token();
        var telemetry2 = new AgentTelemetry(null, mapper, checkpoints);
        String traceId2 = telemetry2.openOrResume(token2);
        assertEquals(traceId1, traceId2);
        telemetry2.modelCall("CRITIC", "prompt3", "pass", 1, 2, System.nanoTime());
        telemetry2.markAttemptFinished("COMPLETED");
        telemetry2.flushCurrent(token2, TaskStage.COMPLETED);

        Map<String, Object> latest = telemetry2.latest(10L, "多尝试追踪", AnalysisMode.GENERAL);
        assertEquals(traceId1, latest.get("traceId"));
        assertEquals(3L, ((Number) latest.get("cumulativeModelCalls")).longValue());
        assertEquals(1L, ((Number) latest.get("attemptModelCalls")).longValue());
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> attempts = (List<Map<String, Object>>) latest.get("attempts");
        assertEquals(2, attempts.size());
        assertEquals("INTERRUPTED", attempts.get(0).get("status"));
        assertEquals("COMPLETED", attempts.get(1).get("status"));
        telemetry2.clear();
    }

    @Test
    void resumeFlushedBeforeCall() {
        var db = new CheckpointContractTest.InMemoryCheckpointMapper();
        var checkpoints = new AgentCheckpointService(null, mapper, new AgentCheckpointRepository(null, mapper, db));
        AnalysisTaskMsg msg = new AnalysisTaskMsg(
                11L, AnalysisTaskMsg.START_ANALYSIS, "a".repeat(32), "草稿接续", AnalysisMode.GENERAL.name(), "m-res", null);
        checkpoints.reserve(msg, null, System.currentTimeMillis() + 5_000L);
        var token = checkpoints.claim(msg, System.currentTimeMillis() + 5_000L).token();

        var telemetry = new AgentTelemetry(null, mapper, checkpoints);
        telemetry.openOrResume(token);
        assertTrue(telemetry.recordDraftResumed(token, 1, 1L, "ctx1:abc", List.of("S0.A")));
        // 同一次尝试内对同一草稿版本去重，只计 1 次。
        assertFalse(telemetry.recordDraftResumed(token, 1, 1L, "ctx1:abc", List.of("S0.A")));

        // 即使后续尚未调用 Critic 或内存清空，DB 中已落盘 criticCheckpointResumes=1。
        Map<String, Object> persisted = checkpoints.loadTraceDb(11L, token.goalDigest(), "m-res");
        assertNotNull(persisted);
        assertEquals(1L, ((Number) persisted.get("criticCheckpointResumes")).longValue());
        telemetry.clear();
    }

    @Test
    void unknownOutcome() {
        var db = new CheckpointContractTest.InMemoryCheckpointMapper();
        var checkpoints = new AgentCheckpointService(null, mapper, new AgentCheckpointRepository(null, mapper, db));
        AnalysisTaskMsg msg = new AnalysisTaskMsg(
                12L, AnalysisTaskMsg.START_ANALYSIS, "a".repeat(32), "在途崩溃", AnalysisMode.GENERAL.name(), "m-unk", null);
        checkpoints.reserve(msg, null, System.currentTimeMillis() + 5_000L);

        // 进程 1 在发出 Critic HTTP 请求前落盘 START，随后硬崩溃（从未写 END）。
        var token1 = checkpoints.claim(msg, System.currentTimeMillis() + 5_000L).token();
        var t1 = new AgentTelemetry(null, mapper, checkpoints);
        t1.openOrResume(token1);
        t1.recordModelRequestStart("CRITIC", "req-in-flight-1");
        t1.clear();

        // 进程 2 接管时必须把该未闭环请求标记为 UNKNOWN（不假称模型没执行）。
        var token2 = checkpoints.claim(msg, System.currentTimeMillis() + 5_000L).token();
        var t2 = new AgentTelemetry(null, mapper, checkpoints);
        t2.openOrResume(token2);
        @SuppressWarnings("unchecked")
        List<AgentTelemetry.TimelineEvent> timeline =
                (List<AgentTelemetry.TimelineEvent>) t2.snapshotCurrent().get("timeline");
        assertTrue(timeline.stream().anyMatch(ev ->
                "req-in-flight-1".equals(ev.requestId()) && "UNKNOWN".equals(ev.outcome())));
        t2.clear();
    }

    @Test
    void preTransportDbFailureFailsClosedAndSuccessPersistsUsageAtomically() {
        var db = new CheckpointContractTest.InMemoryCheckpointMapper();
        AgentCheckpointService realCheckpoints = new AgentCheckpointService(
                null, mapper, new AgentCheckpointRepository(null, mapper, db));
        AgentCheckpointService spyCheckpoints = spy(realCheckpoints);

        AnalysisTaskMsg msg = new AnalysisTaskMsg(
                13L, AnalysisTaskMsg.START_ANALYSIS, "a".repeat(32), "持久审计", AnalysisMode.GENERAL.name(), "m-dur", null);
        spyCheckpoints.reserve(msg, null, System.currentTimeMillis() + 5_000L);
        var token = spyCheckpoints.claim(msg, System.currentTimeMillis() + 5_000L).token();

        var telemetry = new AgentTelemetry(null, mapper, spyCheckpoints);
        telemetry.openOrResume(token);

        ThreadPoolTaskExecutor pool = new ThreadPoolTaskExecutor();
        pool.setCorePoolSize(1);
        pool.setMaxPoolSize(1);
        pool.initialize();
        try {
            // 1) 外发请求前落盘 START 遭遇 DB 故障：必须 Fail-Closed，绝不调用底层模型。
            doThrow(new IllegalStateException("db unavailable"))
                    .when(spyCheckpoints).saveTraceFenced(eq(token), any(), any());
            AtomicInteger providerCalls = new AtomicInteger();
            DeepSeekUtils deepSeek = new DeepSeekUtils(
                    "k", "http://127.0.0.1:1/v1", "m", 5L, 1D, 2D, 0D, telemetry, mapper, pool) {
                @Override
                protected ChatResponse providerChat(ChatModel model, SystemMessage sys, UserMessage user) {
                    providerCalls.incrementAndGet();
                    return ChatResponse.builder()
                            .aiMessage(AiMessage.from("{\"understoodGoal\":\"g\",\"tasks\":[\"t1\"]}"))
                            .build();
                }
            };
            VideoContext ctx = new VideoContext("local", "持久审计",
                    List.of(new VideoContext.VideoSegment(0, 1000, "文本", List.of(), List.of())));
            assertThrows(RuntimeException.class, () -> deepSeek.plan(ctx, ""));
            assertEquals(0, providerCalls.get(), "Provider must not be called when durable START write fails");

            // 2) 恢复 DB 后：SUCCESS 与 modelCalls/token 用量必须在同一次 saveTraceFenced 中原子落盘。
            reset(spyCheckpoints);
            List<Map<String, Object>> persistedSnapshots = new ArrayList<>();
            doAnswer(inv -> {
                @SuppressWarnings("unchecked")
                Map<String, Object> snap = inv.getArgument(2);
                persistedSnapshots.add(snap);
                return inv.callRealMethod();
            }).when(spyCheckpoints).saveTraceFenced(eq(token), any(), any());

            try (var ignored = AgentExecutionBudget.open(10_000L, stage -> { })) {
                deepSeek.plan(ctx, "");
            }
            assertEquals(1, providerCalls.get());
            Map<String, Object> successWrite = persistedSnapshots.stream()
                    .filter(snap -> {
                        @SuppressWarnings("unchecked")
                        List<AgentTelemetry.TimelineEvent> tl = (List<AgentTelemetry.TimelineEvent>) snap.get("timeline");
                        return tl != null && tl.stream().anyMatch(e -> "SUCCESS".equals(e.outcome()));
                    })
                    .findFirst().orElseThrow();
            assertEquals(1L, ((Number) successWrite.get("cumulativeModelCalls")).longValue());
            @SuppressWarnings("unchecked")
            Map<String, Object> counters = (Map<String, Object>) successWrite.get("counters");
            assertTrue(((Number) counters.get("inputTokensEstimated")).longValue() > 0);
            assertTrue(((Number) counters.get("outputTokensEstimated")).longValue() > 0);
        } finally {
            telemetry.clear();
            pool.shutdown();
        }
    }
}
