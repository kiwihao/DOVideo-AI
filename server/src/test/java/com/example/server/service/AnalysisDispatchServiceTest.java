package com.example.server.service;

import com.example.server.dto.AgentFeedback;
import com.example.server.dto.AgentState;
import com.example.server.dto.AnalysisMode;
import com.example.server.dto.AnalysisResult;
import com.example.server.dto.AnalysisRunRecord;
import com.example.server.dto.AnalysisTaskMsg;
import com.example.server.dto.TaskStage;
import com.example.server.dto.VideoContext;
import com.example.server.entity.FailedAnalysisTask;
import com.example.server.entity.MediaFile;
import com.example.server.mapper.FailedAnalysisTaskMapper;
import com.example.server.repository.AgentCheckpointRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.redisson.api.RLock;
import org.redisson.api.RRateLimiter;
import org.redisson.api.RedissonClient;
import org.springframework.data.redis.core.ListOperations;
import org.springframework.data.redis.core.SetOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/** UNIT_MOCK: START/REVISE 互斥、发送不确定保同 ID 重试与有界恢复、管理员重放校验。 */
class AnalysisDispatchServiceTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private CheckpointContractTest.InMemoryCheckpointMapper db;
    private AgentCheckpointService checkpointService;
    private StringRedisTemplate redis;
    private Map<String, String> redisValues;
    private RocketMQTemplate mq;
    private RedissonClient redisson;
    private MediaService mediaService;
    private TaskEventService eventService;
    private AiService aiService;
    private AnalysisDispatchService dispatchService;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        db = new CheckpointContractTest.InMemoryCheckpointMapper();
        redis = mock(StringRedisTemplate.class);
        redisValues = new ConcurrentHashMap<>();
        ValueOperations<String, String> valueOps = mock(ValueOperations.class);
        SetOperations<String, String> setOps = mock(SetOperations.class);
        ListOperations<String, String> listOps = mock(ListOperations.class);
        when(redis.opsForValue()).thenReturn(valueOps);
        when(redis.opsForSet()).thenReturn(setOps);
        when(redis.opsForList()).thenReturn(listOps);
        when(valueOps.get(anyString())).thenAnswer(inv -> redisValues.get(inv.getArgument(0)));
        doAnswer(inv -> {
            redisValues.put(inv.getArgument(0), inv.getArgument(1));
            return null;
        }).when(valueOps).set(anyString(), anyString(), any());
        when(redis.delete(anyString())).thenAnswer(inv -> redisValues.remove(inv.getArgument(0)) != null);
        when(redis.hasKey(anyString())).thenAnswer(inv -> redisValues.containsKey(inv.getArgument(0)));

        AgentCheckpointRepository repo = new AgentCheckpointRepository(null, mapper, db);
        checkpointService = new AgentCheckpointService(redis, mapper, repo);

        mq = mock(RocketMQTemplate.class);
        redisson = mock(RedissonClient.class);
        RRateLimiter limiter = mock(RRateLimiter.class);
        when(limiter.tryAcquire()).thenReturn(true);
        when(redisson.getRateLimiter(anyString())).thenReturn(limiter);
        RLock lock = mock(RLock.class);
        when(lock.isLocked()).thenReturn(false);
        when(redisson.getLock(anyString())).thenReturn(lock);

        mediaService = mock(MediaService.class);
        when(mediaService.contentHash(7L)).thenReturn("a".repeat(32));
        eventService = mock(TaskEventService.class);
        aiService = mock(AiService.class);
        when(aiService.prepareRevisionPlan(any(), any())).thenReturn(
                new AgentState.AgentPlan("核验目标", List.of("核验结论1")));

        dispatchService = new AnalysisDispatchService(
                aiService, mediaService, redis, mq, redisson, eventService,
                checkpointService, "video-analysis-topic", 1_000L, 3);
    }

    @Test
    void startRevisionExclude() {
        MediaFile media = media(7L);
        assertEquals(AnalysisDispatchService.SubmissionResult.ACCEPTED,
                dispatchService.submit(media, "核验目标", null, AnalysisMode.GENERAL));

        // 即使 Redis activeKey 丢失，DB 非终态运行头依然阻止并发 REVISE_ANALYSIS。
        redisValues.clear();
        AgentFeedback feedback = new AgentFeedback(
                7L, "核验目标", null, 1, null, "修订", null, List.of("核验结论1"), null, null, null);
        assertEquals(AnalysisDispatchService.SubmissionResult.DUPLICATE,
                dispatchService.submit(media, "核验目标", feedback, AnalysisMode.GENERAL));

        // 明确发送拒绝（IllegalArgumentException）回滚未 claim 预留后，才能提交新任务。
        ArgumentCaptor<AnalysisTaskMsg> sent = ArgumentCaptor.forClass(AnalysisTaskMsg.class);
        verify(mq).convertAndSend(eq("video-analysis-topic"), sent.capture());
        assertEquals("a".repeat(32), sent.getValue().getContentHash());
        assertTrue(sent.getValue().hasMessageId());
        assertNull(sent.getValue().getRevisionId());
    }

    @Test
    void uncertainSendSameId() {
        MediaFile media = media(7L);
        // 首次与重试均发生不确定传输异常：保留运行头与同一 messageId，等待有界恢复重投。
        doThrow(new RuntimeException("broker timeout"))
                .doThrow(new RuntimeException("broker timeout 2"))
                .doNothing()
                .when(mq).convertAndSend(eq("video-analysis-topic"), any(AnalysisTaskMsg.class));

        assertEquals(AnalysisDispatchService.SubmissionResult.ACCEPTED,
                dispatchService.submit(media, "核验目标", null, AnalysisMode.GENERAL));

        ArgumentCaptor<AnalysisTaskMsg> sent = ArgumentCaptor.forClass(AnalysisTaskMsg.class);
        verify(mq, times(2)).convertAndSend(eq("video-analysis-topic"), sent.capture());
        String firstId = sent.getAllValues().get(0).getMessageId();
        assertEquals(firstId, sent.getAllValues().get(1).getMessageId());

        // 到期后有界恢复必须以同一个 messageId 重投。
        int republished = dispatchService.republishStaleRuns(System.currentTimeMillis() + 5_000L);
        assertEquals(1, republished);
        verify(mq, times(3)).convertAndSend(eq("video-analysis-topic"), sent.capture());
        assertEquals(firstId, sent.getValue().getMessageId());

        // 明确的不可恢复参数拒绝且未 claim 时应回滚预留。
        MediaFile media2 = media(8L);
        when(mediaService.contentHash(8L)).thenReturn("b".repeat(32));
        doThrow(new IllegalArgumentException("bad payload"))
                .when(mq).convertAndSend(eq("video-analysis-topic"), argThat((AnalysisTaskMsg m) -> m != null && Long.valueOf(8L).equals(m.getMediaId())));
        assertEquals(AnalysisDispatchService.SubmissionResult.FAILED,
                dispatchService.submit(media2, "坏任务", null, AnalysisMode.GENERAL));
        assertNull(checkpointService.loadRun(8L, "坏任务", AnalysisMode.GENERAL));

        // 首次发送不确定（timeout），二次重试抛出 IllegalArgumentException：必须保留预留，绝不误删。
        MediaFile media3 = media(9L);
        when(mediaService.contentHash(9L)).thenReturn("c".repeat(32));
        doThrow(new RuntimeException("first send timeout"))
                .doThrow(new IllegalArgumentException("second attempt error"))
                .when(mq).convertAndSend(eq("video-analysis-topic"), argThat((AnalysisTaskMsg m) -> m != null && Long.valueOf(9L).equals(m.getMediaId())));
        assertEquals(AnalysisDispatchService.SubmissionResult.ACCEPTED,
                dispatchService.submit(media3, "不确定后拒任务", null, AnalysisMode.GENERAL));
        assertNotNull(checkpointService.loadRun(9L, "不确定后拒任务", AnalysisMode.GENERAL));
    }

    @Test
    void exhaustedRecoveryTransitionsToFailedAndRedisOutageDoesNotBlockMq() {
        FailedAnalysisTaskService failedService = mock(FailedAnalysisTaskService.class);
        when(failedService.record(any(), anyLong(), any())).thenReturn(701L);
        AnalysisDispatchService service = new AnalysisDispatchService(
                aiService, mediaService, redis, mq, redisson, eventService,
                checkpointService, failedService, "video-analysis-topic", "video-analysis-dlq", 1_000L, 3);

        // Redis 写入抛出异常，MQ 发送全部持续失败 3 次（全恢复窗口）。
        ValueOperations<String, String> valueOps = redis.opsForValue();
        doThrow(new RuntimeException("redis down")).when(valueOps).set(anyString(), anyString(), any());
        doThrow(new RuntimeException("broker down"))
                .when(mq).convertAndSend(eq("video-analysis-topic"), any(AnalysisTaskMsg.class));

        MediaFile media = media(7L);
        assertEquals(AnalysisDispatchService.SubmissionResult.ACCEPTED,
                service.submit(media, "恢复耗尽测试", null, AnalysisMode.GENERAL));

        long now = System.currentTimeMillis() + 5_000L;
        for (int attempt = 1; attempt <= 3; attempt++) {
            service.republishStaleRuns(now);
            now += 5_000L;
        }
        // 3 次发送耗尽后下一次扫描必须把运行头收敛到可观测终态 FAILED 并落盘台账，解除永久卡死。
        service.republishStaleRuns(now);
        AnalysisRunRecord exhausted = checkpointService.loadRun(7L, "恢复耗尽测试", AnalysisMode.GENERAL);
        assertEquals(AnalysisRunRecord.Phase.FAILED, exhausted.phase());
        assertEquals("DISPATCH_RECOVERY_EXHAUSTED", exhausted.errorCode());
        assertEquals(701L, exhausted.failureLedgerId());
        // 恢复 MQ 与 Redis 后，新用户提交不再被永久 DUPLICATE 锁死。
        reset(mq, valueOps);
        assertEquals(AnalysisDispatchService.SubmissionResult.ACCEPTED,
                service.submit(media, "恢复耗尽测试", null, AnalysisMode.GENERAL));
    }

    @Test
    void replayOnlyCurrentFailure() {
        MediaFile media = media(7L);
        VideoContext ctx = new VideoContext("local", "核验目标",
                List.of(new VideoContext.VideoSegment(0, 60_000, "一号厅", List.of(), List.of())));
        checkpointService.saveContext(7L, ctx);

        // 先发起一条修订，保存草稿，再模拟永久失败并登记 failureLedgerId=101。
        AgentFeedback feedback = new AgentFeedback(
                7L, "核验目标", null, 1, null, "修订", null, List.of("核验结论1"), null, null, null);
        assertEquals(AnalysisDispatchService.SubmissionResult.ACCEPTED,
                dispatchService.submit(media, "核验目标", feedback, AnalysisMode.REVIEW));
        AnalysisRunRecord reserved = checkpointService.loadRun(7L, "核验目标", AnalysisMode.REVIEW);
        AgentCheckpointService.ClaimResult claim = checkpointService.claim(
                reserved.dispatchPayload(), System.currentTimeMillis() + 5_000L);
        assertEquals(AgentCheckpointService.ClaimKind.CLAIMED, claim.kind());
        assertTrue(claim.appliedFreshRevision());

        AgentState.AgentPlan plan = new AgentState.AgentPlan("核验目标", List.of("核验结论1"));
        AnalysisResult draftResult = new AnalysisResult("报告", List.of("在一号厅"),
                List.of(new AnalysisResult.Evidence(0, "ASR", "一号厅", "在一号厅")), List.of(), List.of());
        AgentState draft = new AgentState("核验目标", plan, draftResult, null, 1, List.of(), List.of(0),
                new AgentState.DraftMeta(claim.token().messageId(), claim.token().revisionId(), 1L, ctx.fingerprint(), List.of(0)));
        checkpointService.saveExecutionState(claim.token(), draft, Map.of("traceId", "t1"));
        checkpointService.recordTerminalFailure(claim.token(), AnalysisRunRecord.Phase.DEAD_LETTERED,
                TaskStage.DEAD_LETTERED, "DEAD_LETTERED", "RuntimeException", 101L, Map.of("traceId", "t1"));

        FailedAnalysisTaskMapper taskMapper = mock(FailedAnalysisTaskMapper.class);
        FailedAnalysisTaskService failedService = new FailedAnalysisTaskService(
                taskMapper, mq, redis, eventService, checkpointService, mediaService, "video-analysis-topic", 1_000L);

        // 过期台账 ID（99 != 101）必须被拒绝。
        FailedAnalysisTask stale = failedRow(99L, 7L, AnalysisTaskMsg.REVISE_ANALYSIS, "核验目标", AnalysisMode.REVIEW);
        when(taskMapper.selectById(99L)).thenReturn(stale);
        assertThrows(IllegalArgumentException.class, () -> failedService.replay(99L));

        // 当前失败头台账 ID（101）允许重放：分配新 messageId、保留 revisionId & applied，并原子重绑草稿。
        FailedAnalysisTask current = failedRow(101L, 7L, AnalysisTaskMsg.REVISE_ANALYSIS, "核验目标", AnalysisMode.REVIEW);
        when(taskMapper.selectById(101L)).thenReturn(current);
        when(taskMapper.updateById(current)).thenReturn(1);
        failedService.replay(101L);

        AnalysisRunRecord afterReplay = checkpointService.loadRun(7L, "核验目标", AnalysisMode.REVIEW);
        assertNotEquals(reserved.messageId(), afterReplay.messageId());
        assertEquals(reserved.revisionId(), afterReplay.revisionId());
        assertEquals(TaskStage.MANUAL_REPLAY, afterReplay.stage());

        AgentState reboundDraft = checkpointService.loadCriticStateDb(7L, "核验目标", AnalysisMode.REVIEW);
        assertNotNull(reboundDraft);
        assertEquals(afterReplay.messageId(), reboundDraft.meta().messageId());
        assertEquals(reserved.revisionId(), reboundDraft.meta().revisionId());
    }

    private MediaFile media(Long id) {
        MediaFile f = new MediaFile();
        f.setId(id);
        f.setUserId(1L);
        f.setFilePath("local://v" + id);
        return f;
    }

    private FailedAnalysisTask failedRow(Long id, Long mediaId, String action, String goal, AnalysisMode mode) {
        FailedAnalysisTask t = new FailedAnalysisTask();
        t.setId(id);
        t.setMediaId(mediaId);
        t.setAction(action);
        t.setMode(mode.name());
        t.setContentHash("a".repeat(32));
        t.setUserGoal(goal);
        t.setStatus("FAILED");
        return t;
    }
}
