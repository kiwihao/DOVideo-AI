package com.example.server.consumer;

import com.example.server.dto.AgentState;
import com.example.server.dto.AnalysisMode;
import com.example.server.dto.AnalysisResult;
import com.example.server.dto.AnalysisRunRecord;
import com.example.server.dto.AnalysisTaskMsg;
import com.example.server.dto.TaskStage;
import com.example.server.dto.TaskStatus;
import com.example.server.dto.VideoContext;
import com.example.server.entity.MediaFile;
import com.example.server.mapper.MediaFileMapper;
import com.example.server.repository.AgentCheckpointRepository;
import com.example.server.service.AgentCheckpointService;
import com.example.server.service.AgentLoopService;
import com.example.server.service.AgentTelemetry;
import com.example.server.service.AiService;
import com.example.server.service.AnalysisDispatchService;
import com.example.server.service.CheckpointContractTest;
import com.example.server.service.FailedAnalysisTaskService;
import com.example.server.service.MediaService;
import com.example.server.service.TaskEventService;
import com.example.server.service.VideoContextService;
import com.example.server.service.mode.ModeRegistry;
import com.example.server.utils.AnalysisTaskKeys;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.data.redis.core.SetOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/** UNIT_MOCK: 消费者锁争用、过期围栏、重投幂等、修订重复无误死信、跨媒体复用边界与原子终结。 */
class VideoAnalysisConsumerTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private CheckpointContractTest.InMemoryCheckpointMapper db;
    private AgentCheckpointService checkpointService;
    private AgentTelemetry telemetry;
    private StringRedisTemplate redis;
    private Map<String, String> redisValues;
    private RedissonClient redisson;
    private RLock lock;
    private RocketMQTemplate mq;
    private FailedAnalysisTaskService failedTasks;
    private MediaService mediaService;
    private TaskEventService eventService;
    private AiService aiService;
    private VideoAnalysisConsumer consumer;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() throws Exception {
        db = new CheckpointContractTest.InMemoryCheckpointMapper();
        redis = mock(StringRedisTemplate.class);
        redisValues = new ConcurrentHashMap<>();
        ValueOperations<String, String> valueOps = mock(ValueOperations.class);
        SetOperations<String, String> setOps = mock(SetOperations.class);
        when(redis.opsForValue()).thenReturn(valueOps);
        when(redis.opsForSet()).thenReturn(setOps);
        when(valueOps.get(anyString())).thenAnswer(inv -> redisValues.get(inv.getArgument(0)));
        doAnswer(inv -> {
            redisValues.put(inv.getArgument(0), inv.getArgument(1));
            return null;
        }).when(valueOps).set(anyString(), anyString(), any());
        when(redis.delete(anyString())).thenAnswer(inv -> redisValues.remove(inv.getArgument(0)) != null);

        AgentCheckpointRepository repo = new AgentCheckpointRepository(null, mapper, db);
        checkpointService = new AgentCheckpointService(redis, mapper, repo);
        telemetry = new AgentTelemetry(null, mapper, checkpointService);

        redisson = mock(RedissonClient.class);
        lock = mock(RLock.class);
        when(redisson.getLock(anyString())).thenReturn(lock);
        when(lock.tryLock(anyLong(), any(TimeUnit.class))).thenReturn(true);
        when(lock.isHeldByCurrentThread()).thenReturn(true);

        mq = mock(RocketMQTemplate.class);
        failedTasks = mock(FailedAnalysisTaskService.class);
        mediaService = mock(MediaService.class);
        when(mediaService.exists(anyLong())).thenReturn(true);
        eventService = mock(TaskEventService.class);
        aiService = mock(AiService.class);

        consumer = new VideoAnalysisConsumer(
                aiService, redisson, redis, checkpointService, mq, failedTasks,
                mediaService, eventService, telemetry, "video-analysis-dead-topic", 1L, 1_000L);
    }

    @Test
    void busyLockNoAckOrFailure() throws Exception {
        String hash = "a".repeat(32);
        String goal = "核验地点";
        AnalysisTaskMsg msg = new AnalysisTaskMsg(
                1L, AnalysisTaskMsg.START_ANALYSIS, hash, goal, AnalysisMode.GENERAL.name(), "msg-busy", null);
        checkpointService.reserve(msg, null, System.currentTimeMillis() + 5_000L);
        String activeKey = AnalysisTaskKeys.active(hash, AnalysisTaskKeys.goalDigest(goal, AnalysisMode.GENERAL));
        redisValues.put(activeKey, "msg-busy");

        when(lock.tryLock(anyLong(), any(TimeUnit.class))).thenReturn(false);
        assertThrows(VideoAnalysisConsumer.LockContentionException.class, () -> consumer.onMessage(msg));

        // 绝不计入业务失败次数、不清理 activeKey、不发 FAILED、不进死信。
        AnalysisRunRecord run = checkpointService.loadRun(1L, goal, AnalysisMode.GENERAL);
        assertEquals(0, run.failures());
        assertEquals(AnalysisRunRecord.Phase.QUEUED, run.phase());
        assertEquals("msg-busy", redisValues.get(activeKey));
        verify(failedTasks, never()).record(any(), anyLong(), any());
        verify(mq, never()).convertAndSend(eq("video-analysis-dead-topic"), any(Object.class));
        verify(eventService, never()).publishAnalysis(anyLong(), anyString(), any(), any(), eq(TaskStage.DEAD_LETTERED));
    }

    @Test
    void staleFenceCannotWrite() {
        String hash = "a".repeat(32);
        String goal = "核验地点";
        AnalysisTaskMsg msg = new AnalysisTaskMsg(
                1L, AnalysisTaskMsg.START_ANALYSIS, hash, goal, AnalysisMode.GENERAL.name(), "msg-1", null);
        checkpointService.reserve(msg, null, System.currentTimeMillis() + 5_000L);
        String activeKey = AnalysisTaskKeys.active(hash, AnalysisTaskKeys.goalDigest(goal, AnalysisMode.GENERAL));

        // 真实模拟竞态失锁：消费者 A 拿到 fence=1 后，消费者 B 真正调用 claim() 推进到 fence=2 并占用 activeKey="msg-1:2"，
        // 随后消费者 A 遭遇永久异常（IllegalArgumentException）：
        // 围栏必须在写台账/发死信之前拦截，确保 0 台账、0 死信、0 FAILED 事件、且不误删继任者 activeKey！
        when(aiService.asyncAnalyze(any(AnalysisRunRecord.RunToken.class), eq(msg))).thenAnswer(inv -> {
            AgentCheckpointService.ClaimResult successor = checkpointService.claim(msg, System.currentTimeMillis() + 5_000L);
            assertEquals(2L, successor.token().fence());
            redisValues.put(activeKey, successor.token().messageId() + ":" + successor.token().fence());
            throw new IllegalArgumentException("permanent error on stale worker A");
        });

        assertDoesNotThrow(() -> consumer.onMessage(msg));
        assertEquals("msg-1:2", redisValues.get(activeKey));
        assertEquals(AnalysisRunRecord.Phase.PROCESSING, checkpointService.loadRun(1L, goal, AnalysisMode.GENERAL).phase());
        verify(failedTasks, never()).record(any(), anyLong(), any());
        verify(mq, never()).convertAndSend(eq("video-analysis-dead-topic"), any(Object.class));
        verify(eventService, never()).publishAnalysis(anyLong(), anyString(), any(),
                argThat(s -> s != null && s.state() == TaskStatus.State.FAILED), any());
    }

    @Test
    void postCommitReadErrorNeverDowngradesCompletedAndDlqOutboxRetriesIdempotently() {
        String hash = "a".repeat(32);
        String goal = "核验后置隔离";
        AnalysisTaskMsg msg = new AnalysisTaskMsg(
                1L, AnalysisTaskMsg.START_ANALYSIS, hash, goal, AnalysisMode.GENERAL.name(), "msg-post", null);
        checkpointService.reserve(msg, null, System.currentTimeMillis() + 5_000L);
        VideoContext ctx = sampleContext(goal);
        checkpointService.saveContext(1L, ctx);

        when(aiService.asyncAnalyze(any(AnalysisRunRecord.RunToken.class), eq(msg))).thenAnswer(inv -> {
            AnalysisRunRecord.RunToken tok = inv.getArgument(0);
            return checkpointService.finish(tok, passedState(goal, tok, ctx), Map.of("traceId", "t-post"), null, null);
        });
        // 提交前存在性检查通过，提交后 mediaService.exists 抛临时异常：绝不能进入业务失败重试或降级已提交的 COMPLETED。
        when(mediaService.exists(1L)).thenReturn(true).thenThrow(new RuntimeException("db read blip"));

        assertDoesNotThrow(() -> consumer.onMessage(msg));
        assertEquals(AnalysisRunRecord.Phase.COMPLETED, checkpointService.loadRun(1L, goal, AnalysisMode.GENERAL).phase());
        verify(failedTasks, never()).record(any(), anyLong(), any());

        // DLQ Broker 抖动时：台账与 DEAD_LETTERED(dlqPending=true) 原子落库一次，不重抛重复执行；
        // 后续定时恢复扫描幂等补发 DLQ 并清除 dlqPending。
        when(mediaService.exists(2L)).thenReturn(true);
        when(mediaService.contentHash(2L)).thenReturn("b".repeat(32));
        AnalysisTaskMsg permMsg = new AnalysisTaskMsg(
                2L, AnalysisTaskMsg.START_ANALYSIS, "b".repeat(32), "永久失败", AnalysisMode.GENERAL.name(), "msg-dlq", null);
        checkpointService.reserve(permMsg, null, System.currentTimeMillis() + 5_000L);
        when(aiService.asyncAnalyze(any(AnalysisRunRecord.RunToken.class), eq(permMsg)))
                .thenThrow(new IllegalArgumentException("bad video"));
        when(failedTasks.record(eq(permMsg), anyLong(), any())).thenReturn(88L);
        doThrow(new RuntimeException("dlq broker down"))
                .doNothing()
                .when(mq).convertAndSend(eq("video-analysis-dead-topic"), eq(permMsg));

        assertDoesNotThrow(() -> consumer.onMessage(permMsg));
        AnalysisRunRecord deadRun = checkpointService.loadRun(2L, "永久失败", AnalysisMode.GENERAL);
        assertEquals(AnalysisRunRecord.Phase.DEAD_LETTERED, deadRun.phase());
        assertEquals(88L, deadRun.failureLedgerId());
        assertTrue(deadRun.isDlqPending());
        verify(failedTasks, times(1)).record(eq(permMsg), anyLong(), any());

        AnalysisDispatchService dispatch = new AnalysisDispatchService(
                aiService, mediaService, redis, mq, redisson, eventService,
                checkpointService, failedTasks, "video-analysis-topic", "video-analysis-dead-topic", 1_000L, 3);
        assertEquals(1, dispatch.republishStaleRuns(System.currentTimeMillis() + 5_000L));
        assertFalse(checkpointService.loadRun(2L, "永久失败", AnalysisMode.GENERAL).isDlqPending());
        verify(failedTasks, times(1)).record(eq(permMsg), anyLong(), any());
    }

    @Test
    void missingContextWithSavedDraftRejectsWithoutRebuildAndLocalDraftBeatsSharedReuse() {
        MediaFileMapper mediaMapper = mock(MediaFileMapper.class);
        MediaFile m10 = new MediaFile();
        m10.setId(10L);
        m10.setUserId(1L);
        m10.setFilePath("local://v10");
        when(mediaMapper.selectById(10L)).thenReturn(m10);
        when(mediaService.contentHash(10L)).thenReturn("d".repeat(32));

        VideoContextService ctxBuilder = mock(VideoContextService.class);
        AgentLoopService loopService = mock(AgentLoopService.class);
        AiService realAi = new AiService(
                mediaMapper, ctxBuilder, null, loopService, checkpointService, telemetry,
                mediaService, eventService, redisson, redis, new ModeRegistry());

        String hash = "d".repeat(32);
        String goal = "核验缺失上下文";
        VideoContext oldCtx = sampleContext(goal);
        checkpointService.saveContext(10L, oldCtx);

        AnalysisTaskMsg msg = new AnalysisTaskMsg(
                10L, AnalysisTaskMsg.START_ANALYSIS, hash, goal, AnalysisMode.GENERAL.name(), "msg-miss-ctx", null);
        checkpointService.reserve(msg, null, System.currentTimeMillis() + 5_000L);
        var claim = checkpointService.claim(msg, System.currentTimeMillis() + 5_000L);
        AgentState draft = new AgentState(goal, new AgentState.AgentPlan(goal, List.of("核对")),
                passedState(goal, claim.token(), oldCtx).result(), null, 1, List.of(), List.of(0),
                new AgentState.DraftMeta("msg-miss-ctx", null, 1L, oldCtx.fingerprint(), List.of(0), List.of("S0.A")));
        checkpointService.saveExecutionState(claim.token(), draft, Map.of());

        // 模拟 media:context 被删除且 Redis 中存在同哈希的共享完成键：
        // 恢复时必须先校验本地草稿与缺失上下文，零重建/零共享抢跑直接抛 ContextChangedException。
        db.delete(10L, "media:context");
        redisValues.put(AnalysisTaskKeys.completed(hash, AnalysisTaskKeys.goalDigest(goal, AnalysisMode.GENERAL)), "99");

        assertThrows(AgentCheckpointService.ContextChangedException.class,
                () -> realAi.asyncAnalyze(claim.token(), msg));
        verifyNoInteractions(ctxBuilder);
        verifyNoInteractions(loopService);
    }

    @Test
    void recoveryAfterBrokerExhaustion() {
        String hash = "a".repeat(32);
        String goal = "核验地点";
        AnalysisTaskMsg msg = new AnalysisTaskMsg(
                1L, AnalysisTaskMsg.START_ANALYSIS, hash, goal, AnalysisMode.GENERAL.name(), "msg-rec", null);
        checkpointService.reserve(msg, null, System.currentTimeMillis() - 10_000L);

        // 第一次执行临时失败（failures=1 < 3），进入 RETRYING，但假设 Broker 重试耗尽不再重投。
        when(aiService.asyncAnalyze(any(AnalysisRunRecord.RunToken.class), eq(msg)))
                .thenThrow(new IllegalStateException("transient timeout"));
        assertThrows(IllegalStateException.class, () -> consumer.onMessage(msg));
        assertEquals(AnalysisRunRecord.Phase.RETRYING,
                checkpointService.loadRun(1L, goal, AnalysisMode.GENERAL).phase());

        // 有界定时恢复扫描检测到过期 RETRYING 任务并重投同一 messageId。
        AnalysisDispatchService dispatch = new AnalysisDispatchService(
                aiService, mediaService, redis, mq, redisson, eventService,
                checkpointService, "video-analysis-topic", 1_000L, 3);
        when(lock.isLocked()).thenReturn(false);
        assertEquals(1, dispatch.republishStaleRuns(System.currentTimeMillis() + 5_000L));
        verify(mq).convertAndSend(eq("video-analysis-topic"),
                argThat((AnalysisTaskMsg m) -> m != null && "msg-rec".equals(m.getMessageId())));
    }

    @Test
    void duplicateStartNoRewrite() {
        String hash = "a".repeat(32);
        String goal = "核验地点";
        AnalysisTaskMsg msg = new AnalysisTaskMsg(
                1L, AnalysisTaskMsg.START_ANALYSIS, hash, goal, AnalysisMode.GENERAL.name(), "msg-dup", null);
        checkpointService.reserve(msg, null, System.currentTimeMillis() + 5_000L);
        AgentCheckpointService.ClaimResult claim = checkpointService.claim(msg, System.currentTimeMillis() + 5_000L);
        VideoContext ctx = sampleContext(goal);
        checkpointService.saveContext(1L, ctx);
        AgentState state = passedState(goal, claim.token(), ctx);
        checkpointService.finish(claim.token(), state, Map.of("traceId", "t1"), null, null);

        // 完成后重投相同 START_ANALYSIS：仅 ACK，不调用 aiService，不改写任何检查点。
        consumer.onMessage(msg);
        verifyNoInteractions(aiService);
        verify(failedTasks, never()).record(any(), anyLong(), any());
    }

    @Test
    void staleRevisionNoFalseDlq() {
        String hash = "a".repeat(32);
        String goal = "核验地点";
        AnalysisTaskMsg revMsg = new AnalysisTaskMsg(
                1L, AnalysisTaskMsg.REVISE_ANALYSIS, hash, goal, AnalysisMode.GENERAL.name(), "msg-rev-1", "rev-1");
        AgentState.AgentPlan revPlan = new AgentState.AgentPlan(goal, List.of("修订任务"));
        checkpointService.reserve(revMsg, revPlan, System.currentTimeMillis() + 5_000L);
        AgentCheckpointService.ClaimResult claim = checkpointService.claim(revMsg, System.currentTimeMillis() + 5_000L);
        VideoContext ctx = sampleContext(goal);
        checkpointService.saveContext(1L, ctx);
        AgentState state = passedState(goal, claim.token(), ctx);
        checkpointService.finish(claim.token(), state, Map.of("traceId", "t-rev"), null, null);

        // 修订完成后 revision:{digest} 已被删除；此时 MQ 重投旧 REVISE_ANALYSIS 必须 ACK-only，绝不能误进 DLQ。
        consumer.onMessage(revMsg);
        verifyNoInteractions(aiService);
        verify(failedTasks, never()).record(any(), anyLong(), any());
        verify(mq, never()).convertAndSend(eq("video-analysis-dead-topic"), any(Object.class));
        assertEquals(AnalysisRunRecord.Phase.COMPLETED,
                checkpointService.loadRun(1L, goal, AnalysisMode.GENERAL).phase());
    }

    @Test
    void sourceReuseBoundaries() {
        MediaFileMapper mediaMapper = mock(MediaFileMapper.class);
        MediaFile m1 = new MediaFile();
        m1.setId(1L);
        m1.setUserId(10L);
        m1.setFilePath("local://v1");
        MediaFile m2 = new MediaFile();
        m2.setId(2L);
        m2.setUserId(20L);
        m2.setFilePath("local://v2");
        when(mediaMapper.selectById(1L)).thenReturn(m1);
        when(mediaMapper.selectById(2L)).thenReturn(m2);

        AiService realAi = new AiService(
                mediaMapper, null, null, null, checkpointService, telemetry,
                mediaService, eventService, redisson, redis, new ModeRegistry());

        String hash = "c".repeat(32);
        String goal = "核验地点";
        VideoContext ctx1 = sampleContext(goal);
        checkpointService.saveContext(1L, ctx1);

        // 1) 用户修订产出（REVISE_ANALYSIS）绝不能写回共享 START completedKey，也不能被媒体 2 复用；
        //    即使随后对媒体 1 再跑一条 START 复用本地修订结果，也不得向共享键发布。
        AnalysisTaskMsg rev1 = new AnalysisTaskMsg(
                1L, AnalysisTaskMsg.REVISE_ANALYSIS, hash, goal, AnalysisMode.GENERAL.name(), "m-r1", "r1");
        checkpointService.reserve(rev1, new AgentState.AgentPlan(goal, List.of("定制修订")), System.currentTimeMillis() + 5_000L);
        AgentCheckpointService.ClaimResult c1 = checkpointService.claim(rev1, System.currentTimeMillis() + 5_000L);
        checkpointService.finish(c1.token(), passedState(goal, c1.token(), ctx1), Map.of("traceId", "t-r1"), null, null);

        String completedKey = AnalysisTaskKeys.completed(hash, AnalysisTaskKeys.goalDigest(goal, AnalysisMode.GENERAL));
        assertNull(redisValues.get(completedKey));

        AnalysisTaskMsg start1AfterRev = new AnalysisTaskMsg(
                1L, AnalysisTaskMsg.START_ANALYSIS, hash, goal, AnalysisMode.GENERAL.name(), "m-s1-after", null);
        checkpointService.reserve(start1AfterRev, null, System.currentTimeMillis() + 5_000L);
        AgentCheckpointService.ClaimResult c1After = checkpointService.claim(start1AfterRev, System.currentTimeMillis() + 5_000L);
        realAi.asyncAnalyze(c1After.token(), start1AfterRev);
        assertNull(redisValues.get(completedKey), "START finishing with revision-derived result must never publish shared key");

        AnalysisTaskMsg start2 = new AnalysisTaskMsg(
                2L, AnalysisTaskMsg.START_ANALYSIS, hash, goal, AnalysisMode.GENERAL.name(), "m-s2", null);
        checkpointService.reserve(start2, null, System.currentTimeMillis() + 5_000L);
        AgentCheckpointService.ClaimResult c2 = checkpointService.claim(start2, System.currentTimeMillis() + 5_000L);
        assertNull(realAi.reuseResultFenced(c2.token(), 1L, start2));

        // 2) 非修订 START 已提交完成且内容哈希一致时，媒体 2 可安全复用并重绑自身 metadata。
        MediaFile m3 = new MediaFile();
        m3.setId(3L);
        m3.setUserId(30L);
        m3.setFilePath("local://v3");
        when(mediaMapper.selectById(3L)).thenReturn(m3);
        when(mediaService.contentHash(2L)).thenReturn(hash);
        when(mediaService.contentHash(3L)).thenReturn(hash);
        VideoContext ctx3 = new VideoContext("local://v3", goal, ctx1.segments());
        checkpointService.saveContext(3L, ctx3);
        AnalysisTaskMsg start3 = new AnalysisTaskMsg(
                3L, AnalysisTaskMsg.START_ANALYSIS, hash, goal, AnalysisMode.GENERAL.name(), "m-s3", null);
        checkpointService.reserve(start3, null, System.currentTimeMillis() + 5_000L);
        AgentCheckpointService.ClaimResult c3 = checkpointService.claim(start3, System.currentTimeMillis() + 5_000L);
        checkpointService.finish(c3.token(), passedState(goal, c3.token(), ctx3), Map.of("traceId", "t-s3"), null, null);

        AnalysisRunRecord reused = realAi.reuseResultFenced(c2.token(), 3L, start2);
        assertNotNull(reused);
        assertEquals(AnalysisRunRecord.Phase.COMPLETED, reused.phase());
        AgentState reusedState = checkpointService.loadResultDb(2L, goal, AnalysisMode.GENERAL);
        assertEquals("m-s2", reusedState.meta().messageId());
        assertNull(reusedState.meta().revisionId());
    }

    @Test
    void finishAtomic() {
        String hash = "a".repeat(32);
        String goal = "核验地点";
        AnalysisTaskMsg msg = new AnalysisTaskMsg(
                1L, AnalysisTaskMsg.START_ANALYSIS, hash, goal, AnalysisMode.GENERAL.name(), "msg-fin", null);
        checkpointService.reserve(msg, null, System.currentTimeMillis() + 5_000L);
        VideoContext ctx = sampleContext(goal);
        checkpointService.saveContext(1L, ctx);

        when(aiService.asyncAnalyze(any(AnalysisRunRecord.RunToken.class), eq(msg))).thenAnswer(inv -> {
            AnalysisRunRecord.RunToken tok = inv.getArgument(0);
            return checkpointService.finish(tok, passedState(goal, tok, ctx), Map.of("traceId", "tf"), null, null);
        });
        // 提交后 SSE 通知抛异常，绝不能把已提交的 COMPLETED 降级为失败或重试。
        doThrow(new RuntimeException("redis pubsub down"))
                .when(eventService).publishAnalysis(eq(1L), eq(goal), eq(AnalysisMode.GENERAL), any(), eq(TaskStage.COMPLETED));

        assertDoesNotThrow(() -> consumer.onMessage(msg));
        assertEquals(AnalysisRunRecord.Phase.COMPLETED,
                checkpointService.loadRun(1L, goal, AnalysisMode.GENERAL).phase());
        verify(failedTasks, never()).record(any(), anyLong(), any());
    }

    private VideoContext sampleContext(String goal) {
        return new VideoContext("local://v1", goal,
                List.of(new VideoContext.VideoSegment(0, 60_000, "路演在一号厅", List.of(), List.of())));
    }

    private AgentState passedState(String goal, AnalysisRunRecord.RunToken token, VideoContext ctx) {
        AgentState.AgentPlan plan = new AgentState.AgentPlan(goal, List.of("核对地点"));
        AnalysisResult res = new AnalysisResult("报告", List.of("在一号厅"),
                List.of(new AnalysisResult.Evidence(0, "ASR", "路演在一号厅", "在一号厅")), List.of(), List.of());
        AgentState.CriticResult pass = new AgentState.CriticResult(true, List.of(), List.of(), List.of(), List.of(), "NONE");
        AgentState.DraftMeta meta = new AgentState.DraftMeta(
                token.messageId(), token.revisionId(), 1L, ctx.fingerprint(), List.of(0));
        return new AgentState(goal, plan, res, pass, 1, List.of(), List.of(0), meta);
    }
}
