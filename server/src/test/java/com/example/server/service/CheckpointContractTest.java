package com.example.server.service;

import com.example.server.dto.AgentState;
import com.example.server.dto.AnalysisMode;
import com.example.server.dto.AnalysisResult;
import com.example.server.dto.AnalysisRunRecord;
import com.example.server.dto.AnalysisTaskMsg;
import com.example.server.dto.TaskEvent;
import com.example.server.dto.TaskStage;
import com.example.server.dto.TaskStatus;
import com.example.server.dto.VideoContext;
import com.example.server.mapper.AgentCheckpointMapper;
import com.example.server.repository.AgentCheckpointRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/** UNIT_MOCK: Checkpoint 兼容性、模式隔离、缓存回填边界与事务回滚保护。 */
public class CheckpointContractTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void oldJsonAndMessages() throws Exception {
        AgentState oldState = mapper.readValue("""
                {"goal":"总结视频","round":1,"critique":{"passed":true}}
                """, AgentState.class);
        assertEquals("总结视频", oldState.goal());
        assertNull(oldState.meta());
        assertEquals(List.of(), oldState.decisions());
        assertEquals(List.of(), oldState.segmentIndices());

        AgentCheckpointService.RevisionCheckpoint oldRev = mapper.readValue("""
                {"plan":{"understoodGoal":"g","tasks":["t1"]},"applied":false}
                """, AgentCheckpointService.RevisionCheckpoint.class);
        assertFalse(oldRev.applied());
        assertNull(oldRev.messageId());
        assertNull(oldRev.revisionId());

        AnalysisTaskMsg oldMsg = mapper.readValue("""
                {"mediaId":9,"action":"START_ANALYSIS","contentHash":"abc","userGoal":"目标"}
                """, AnalysisTaskMsg.class);
        assertEquals(9L, oldMsg.getMediaId());
        assertNull(oldMsg.getMode());
        assertEquals(AnalysisMode.GENERAL, AnalysisMode.fromNullable(oldMsg.getMode()));
        assertFalse(oldMsg.hasMessageId());
        assertFalse(oldMsg.hasRevisionId());

        TaskStatus oldStatus = mapper.readValue("""
                {"state":"PROCESSING","result":null,"message":"处理中"}
                """, TaskStatus.class);
        assertEquals(TaskStatus.State.PROCESSING, oldStatus.state());
        assertNull(oldStatus.stage());
        assertNull(oldStatus.seq());

        TaskEvent oldEvent = mapper.readValue("""
                {"state":"COMPLETED","result":"ok","message":"done","stage":"COMPLETED"}
                """, TaskEvent.class);
        assertTrue(oldEvent.terminal());
        assertNull(oldEvent.messageId());
        assertNull(oldEvent.seq());
    }

    @Test
    void modeIsolation() {
        InMemoryCheckpointMapper db = new InMemoryCheckpointMapper();
        AgentCheckpointRepository repo = new AgentCheckpointRepository(null, mapper, db);
        AgentCheckpointService service = new AgentCheckpointService(null, mapper, repo);

        AnalysisTaskMsg general = new AnalysisTaskMsg(
                10L, AnalysisTaskMsg.START_ANALYSIS, "a".repeat(32), "同一目标", AnalysisMode.GENERAL.name(), "m-gen", null);
        AnalysisTaskMsg review = new AnalysisTaskMsg(
                10L, AnalysisTaskMsg.START_ANALYSIS, "a".repeat(32), "同一目标", AnalysisMode.REVIEW.name(), "m-rev", null);

        assertTrue(service.reserve(general, null, 1000L).accepted());
        assertTrue(service.reserve(review, null, 1000L).accepted());

        AnalysisRunRecord genRun = service.loadRun(10L, "同一目标", AnalysisMode.GENERAL);
        AnalysisRunRecord revRun = service.loadRun(10L, "同一目标", AnalysisMode.REVIEW);
        assertEquals("m-gen", genRun.messageId());
        assertEquals("m-rev", revRun.messageId());

        AgentState.AgentPlan genPlan = new AgentState.AgentPlan("通用", List.of("任务G"));
        AgentState.AgentPlan revPlan = new AgentState.AgentPlan("审查", List.of("任务R"));
        service.savePlan(10L, "同一目标", AnalysisMode.GENERAL, genPlan);
        service.savePlan(10L, "同一目标", AnalysisMode.REVIEW, revPlan);
        assertEquals(genPlan, service.loadPlanDb(10L, "同一目标", AnalysisMode.GENERAL));
        assertEquals(revPlan, service.loadPlanDb(10L, "同一目标", AnalysisMode.REVIEW));
    }

    @Test
    @SuppressWarnings("unchecked")
    void fieldMissNeverWritesStage() throws Exception {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        HashOperations<String, Object, Object> hashOps = mock(HashOperations.class);
        when(redis.opsForHash()).thenReturn(hashOps);
        Map<String, Map<Object, Object>> store = new HashMap<>();
        when(hashOps.get(anyString(), any())).thenAnswer(inv ->
                store.getOrDefault(inv.getArgument(0), Map.of()).get(inv.getArgument(1)));
        doAnswer(inv -> {
            store.computeIfAbsent(inv.getArgument(0), k -> new HashMap<>())
                    .put(inv.getArgument(1), inv.getArgument(2));
            return null;
        }).when(hashOps).put(anyString(), any(), any());

        InMemoryCheckpointMapper db = new InMemoryCheckpointMapper();
        AgentCheckpointRepository repo = new AgentCheckpointRepository(redis, mapper, db);

        String redisKey = "agent:checkpoint:1:goal:d1";
        store.computeIfAbsent(redisKey, k -> new HashMap<>()).put("stage", TaskStage.EXECUTOR_COMPLETED.name());
        db.upsert(1L, "goal:d1:plan", TaskStage.PLAN_COMPLETED.name(),
                mapper.writeValueAsString(new AgentState.AgentPlan("目标", List.of("步骤1"))));

        AgentState.AgentPlan loaded = repo.read(1L, "goal:d1:plan", redisKey, "plan", AgentState.AgentPlan.class);
        assertNotNull(loaded);
        assertEquals("目标", loaded.understoodGoal());
        // 缓存未命中回填 plan 绝不能把历史 PLAN_COMPLETED 写回共享 stage 字段。
        assertEquals(TaskStage.EXECUTOR_COMPLETED.name(), store.get(redisKey).get("stage"));
        assertNotNull(store.get(redisKey).get("plan"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void rollbackKeepsRedis() {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        HashOperations<String, Object, Object> hashOps = mock(HashOperations.class);
        when(redis.opsForHash()).thenReturn(hashOps);
        InMemoryCheckpointMapper db = new InMemoryCheckpointMapper();
        AgentCheckpointRepository repo = new AgentCheckpointRepository(redis, mapper, db);

        TransactionSynchronizationManager.initSynchronization();
        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            repo.write(2L, "goal:d2:plan", "goal:d2:stage", "redis:k2",
                    "plan", TaskStage.PLAN_COMPLETED, new AgentState.AgentPlan("g", List.of("t")));
            // 事务尚未提交，Redis 不应收到写入；模拟事务回滚（不触发 afterCommit）。
            verify(hashOps, never()).put(anyString(), any(), any());
            for (TransactionSynchronization sync : TransactionSynchronizationManager.getSynchronizations()) {
                sync.afterCompletion(TransactionSynchronization.STATUS_ROLLED_BACK);
            }
            verify(hashOps, never()).put(anyString(), any(), any());
        } finally {
            TransactionSynchronizationManager.clearSynchronization();
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void lateFillRejected() {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        HashOperations<String, Object, Object> hashOps = mock(HashOperations.class);
        when(redis.opsForHash()).thenReturn(hashOps);
        Map<Object, Object> hash = new HashMap<>();
        hash.put("_generation", "5");
        hash.put("plan", "new-plan");
        when(hashOps.get(eq("redis:k3"), any())).thenAnswer(inv -> hash.get(inv.getArgument(1)));
        doAnswer(inv -> {
            hash.put(inv.getArgument(1), inv.getArgument(2));
            return null;
        }).when(hashOps).put(eq("redis:k3"), any(), any());

        AgentCheckpointRepository repo = new AgentCheckpointRepository(redis, mapper, new InMemoryCheckpointMapper());
        // 旧代际（generation=3）迟到回填必须被拒绝，不能覆盖 generation=5 的已提交缓存。
        repo.cacheFieldIfFresh("redis:k3", "plan", "stale-plan", 3L);
        assertEquals("new-plan", hash.get("plan"));

        repo.cacheCommitted("redis:k3", 4L, Map.of("plan", "stale-plan-2"), false);
        assertEquals("new-plan", hash.get("plan"));

        repo.cacheCommitted("redis:k3", 6L, Map.of("plan", "gen6-plan"), false);
        assertEquals("gen6-plan", hash.get("plan"));
        assertEquals("6", hash.get("_generation"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void coldCacheMissCannotOverwriteNewerGeneration() {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        HashOperations<String, Object, Object> hashOps = mock(HashOperations.class);
        when(redis.opsForHash()).thenReturn(hashOps);
        Map<Object, Object> hash = new HashMap<>();
        when(hashOps.get(eq("redis:cold"), any())).thenAnswer(inv -> hash.get(inv.getArgument(1)));
        doAnswer(inv -> {
            hash.put(inv.getArgument(1), inv.getArgument(2));
            return null;
        }).when(hashOps).put(eq("redis:cold"), any(), any());
        when(redis.delete(eq("redis:cold"))).thenAnswer(inv -> {
            hash.clear();
            return true;
        });

        AgentCheckpointRepository repo = new AgentCheckpointRepository(redis, mapper, new InMemoryCheckpointMapper());
        // 读线程在冷缓存时观察到 expectedGeneration=null，期间修订提交了 gen=2 并清缓存写新 plan。
        assertTrue(repo.cacheCommitted("redis:cold", 2L, Map.of("plan", "rev-plan"), true));
        // 迟到的冷缓存回填（expectedGeneration=null）必须被原子拒绝，绝不能覆盖 gen=2 的新 plan。
        assertFalse(repo.cacheFieldIfFresh("redis:cold", "plan", "stale-old-plan", null));
        assertEquals("rev-plan", hash.get("plan"));
        assertEquals("2", hash.get("_generation"));
    }

    @Test
    void freshStartClearsOldFailedDraftAndTerminalForbidsDowngrade() {
        InMemoryCheckpointMapper db = new InMemoryCheckpointMapper();
        AgentCheckpointService service = new AgentCheckpointService(null, mapper, new AgentCheckpointRepository(null, mapper, db));
        String hash = "a".repeat(32);
        String goal = "核验场地";
        VideoContext ctx = new VideoContext("local://v", goal,
                List.of(new VideoContext.VideoSegment(0, 60_000, "一号厅", List.of(), List.of())));
        service.saveContext(1L, ctx);

        // 1) 一条 REVISE 写下定制计划和未审草稿后死信终止。
        AnalysisTaskMsg rev = new AnalysisTaskMsg(
                1L, AnalysisTaskMsg.REVISE_ANALYSIS, hash, goal, AnalysisMode.GENERAL.name(), "m-rev-fail", "rev-1");
        AgentState.AgentPlan customPlan = new AgentState.AgentPlan(goal, List.of("定制任务"));
        assertTrue(service.reserve(rev, customPlan, 10_000L).accepted());
        var cRev = service.claim(rev, 10_000L);
        AnalysisResult res = new AnalysisResult("报告", List.of("在一号厅"),
                List.of(new AnalysisResult.Evidence(0, "ASR", "一号厅", "在一号厅")), List.of(), List.of());
        AgentState draft = new AgentState(goal, customPlan, res, null, 1, List.of(), List.of(0),
                new AgentState.DraftMeta("m-rev-fail", "rev-1", 1L, ctx.fingerprint(), List.of(0), List.of("S0.A")));
        service.saveExecutionState(cRev.token(), draft, Map.of());
        service.recordTerminalFailure(cRev.token(), AnalysisRunRecord.Phase.DEAD_LETTERED,
                TaskStage.DEAD_LETTERED, "DEAD_LETTERED", "err", 77L, Map.of());

        // 2) 终态运行头禁止被旧令牌降级或覆盖。
        assertThrows(AgentCheckpointService.StaleFenceException.class,
                () -> service.recordTransientFailure(cRev.token(), 3, 20_000L, Map.of()));
        assertThrows(AgentCheckpointService.StaleFenceException.class,
                () -> service.saveExecutionState(cRev.token(), draft, Map.of()));

        // 3) 发起全新 START 后首次 claim 必须清掉上一失败代际遗留的定制 plan / criticState / revision。
        AnalysisTaskMsg freshStart = new AnalysisTaskMsg(
                1L, AnalysisTaskMsg.START_ANALYSIS, hash, goal, AnalysisMode.GENERAL.name(), "m-start-new", null);
        assertTrue(service.reserve(freshStart, null, 10_000L).accepted());
        var cStart = service.claim(freshStart, 10_000L);
        assertEquals(AgentCheckpointService.ClaimKind.CLAIMED, cStart.kind());
        assertNull(service.loadPlanDb(1L, goal, AnalysisMode.GENERAL));
        assertNull(service.loadCriticStateDb(1L, goal, AnalysisMode.GENERAL));
        assertFalse(service.snapshot(1L, goal, AnalysisMode.GENERAL).pendingRevision());

        // 4) 终态 COMPLETED 同样不可被 recordTransientFailure 降级回 RETRYING。
        AgentState doneState = new AgentState(goal, customPlan, res,
                new AgentState.CriticResult(true, List.of(), List.of(), List.of(), List.of(), "NONE"),
                1, List.of(), List.of(0),
                new AgentState.DraftMeta("m-start-new", null, 1L, ctx.fingerprint(), List.of(0), List.of("S0.A")));
        service.finish(cStart.token(), doneState, Map.of(), null, null);
        assertThrows(AgentCheckpointService.StaleFenceException.class,
                () -> service.recordTransientFailure(cStart.token(), 3, 20_000L, Map.of()));
        assertEquals(AnalysisRunRecord.Phase.COMPLETED, service.loadRun(1L, goal, AnalysisMode.GENERAL).phase());
    }

    @Test
    void replayRequiresExactLedgerAndRestoresAppliedRevisionAndDraftOnRollback() {
        InMemoryCheckpointMapper db = new InMemoryCheckpointMapper();
        AgentCheckpointService service = new AgentCheckpointService(null, mapper, new AgentCheckpointRepository(null, mapper, db));
        String hash = "a".repeat(32);
        String goal = "核验场地";
        VideoContext ctx = new VideoContext("local://v", goal,
                List.of(new VideoContext.VideoSegment(0, 60_000, "一号厅", List.of(), List.of())));
        service.saveContext(2L, ctx);

        // 1) 无失败头或 null ledgerId 一律拒绝。
        assertThrows(IllegalArgumentException.class, () -> service.reserveReplay(
                null, 2L, AnalysisTaskMsg.START_ANALYSIS, goal, AnalysisMode.GENERAL, hash, "m-r", 10_000L));
        assertThrows(IllegalArgumentException.class, () -> service.reserveReplay(
                50L, 2L, AnalysisTaskMsg.START_ANALYSIS, goal, AnalysisMode.GENERAL, hash, "m-r", 10_000L));

        // 2) 建立已 applied 的 REVISE 失败现场（含未审草稿和 failureLedgerId=50）。
        AnalysisTaskMsg rev = new AnalysisTaskMsg(
                2L, AnalysisTaskMsg.REVISE_ANALYSIS, hash, goal, AnalysisMode.GENERAL.name(), "m-rev-orig", "rev-2");
        AgentState.AgentPlan customPlan = new AgentState.AgentPlan(goal, List.of("修订项"));
        service.reserve(rev, customPlan, 10_000L);
        var claim = service.claim(rev, 10_000L);
        assertTrue(claim.appliedFreshRevision());
        AnalysisResult res = new AnalysisResult("报告", List.of("在一号厅"),
                List.of(new AnalysisResult.Evidence(0, "ASR", "一号厅", "在一号厅")), List.of(), List.of());
        AgentState draft = new AgentState(goal, customPlan, res, null, 1, List.of(), List.of(0),
                new AgentState.DraftMeta("m-rev-orig", "rev-2", 1L, ctx.fingerprint(), List.of(0), List.of("S0.A")));
        service.saveExecutionState(claim.token(), draft, Map.of());
        service.recordTerminalFailure(claim.token(), AnalysisRunRecord.Phase.DEAD_LETTERED,
                TaskStage.DEAD_LETTERED, "DEAD_LETTERED", "err", 50L, Map.of());

        // 3) 错误台账 ID 或错误 action 拒绝重放。
        assertThrows(IllegalArgumentException.class, () -> service.reserveReplay(
                49L, 2L, AnalysisTaskMsg.REVISE_ANALYSIS, goal, AnalysisMode.GENERAL, hash, "m-bad", 10_000L));
        assertThrows(IllegalArgumentException.class, () -> service.reserveReplay(
                50L, 2L, AnalysisTaskMsg.START_ANALYSIS, goal, AnalysisMode.GENERAL, hash, "m-bad", 10_000L));

        // 4) 合法 REVISE 重放后遭遇确定性发送拒绝：回滚必须完整保留已 applied 修订行并还原草稿原 messageId 与失败头。
        var reserved = service.reserveReplay(
                50L, 2L, AnalysisTaskMsg.REVISE_ANALYSIS, goal, AnalysisMode.GENERAL, hash, "m-replay-new", 10_000L);
        assertEquals("m-replay-new", service.loadCriticStateDb(2L, goal, AnalysisMode.GENERAL).meta().messageId());
        assertTrue(service.rollbackUnclaimedReplay(reserved.msg(), reserved.rollback()));

        AnalysisRunRecord restoredRun = service.loadRun(2L, goal, AnalysisMode.GENERAL);
        assertEquals(AnalysisRunRecord.Phase.DEAD_LETTERED, restoredRun.phase());
        assertEquals(50L, restoredRun.failureLedgerId());
        assertEquals("m-rev-orig", restoredRun.messageId());
        assertEquals("m-rev-orig", service.loadCriticStateDb(2L, goal, AnalysisMode.GENERAL).meta().messageId());
        // 修订检查点行未被误删，再次重放依然可以通过校验。
        var reservedAgain = service.reserveReplay(
                50L, 2L, AnalysisTaskMsg.REVISE_ANALYSIS, goal, AnalysisMode.GENERAL, hash, "m-replay-2", 10_000L);
        assertEquals("rev-2", reservedAgain.msg().getRevisionId());
    }

    @Test
    void unreservedV2AndEvidencelessLegacyQuarantined() {
        InMemoryCheckpointMapper db = new InMemoryCheckpointMapper();
        AgentCheckpointService service = new AgentCheckpointService(null, mapper, new AgentCheckpointRepository(null, mapper, db));
        String hash = "a".repeat(32);

        // 1) 未经 reserve 的 v2 消息不能凭空引导执行。
        AnalysisTaskMsg unreservedV2 = new AnalysisTaskMsg(
                3L, AnalysisTaskMsg.START_ANALYSIS, hash, "无预留任务", AnalysisMode.GENERAL.name(), "m-orphan", null);
        assertEquals(AgentCheckpointService.ClaimKind.LEGACY_ORPHAN_QUARANTINED,
                service.claim(unreservedV2, 10_000L).kind());

        // 2) 无 messageId 且 DB 毫无历史进行中证据的遗留消息必须被隔离。
        AnalysisTaskMsg evidencelessLegacy = new AnalysisTaskMsg(
                3L, AnalysisTaskMsg.START_ANALYSIS, hash, "无证据旧消息", AnalysisMode.GENERAL.name(), null, null);
        assertEquals(AgentCheckpointService.ClaimKind.LEGACY_ORPHAN_QUARANTINED,
                service.claim(evidencelessLegacy, 10_000L).kind());
    }

    public static class InMemoryCheckpointMapper implements AgentCheckpointMapper {
        final Map<String, CheckpointRow> rows = new ConcurrentHashMap<>();

        private String k(Long mediaId, String key) {
            return mediaId + "::" + key;
        }

        @Override
        public String findPayload(Long mediaId, String checkpointKey) {
            CheckpointRow row = rows.get(k(mediaId, checkpointKey));
            return row == null ? null : row.payload();
        }

        @Override
        public String findPayloadForUpdate(Long mediaId, String checkpointKey) {
            return findPayload(mediaId, checkpointKey);
        }

        @Override
        public String findStage(Long mediaId, String checkpointKey) {
            CheckpointRow row = rows.get(k(mediaId, checkpointKey));
            return row == null ? null : row.stage();
        }

        @Override
        public List<CheckpointRow> findByKeyPrefix(String prefix) {
            return rows.values().stream()
                    .filter(r -> r.checkpointKey().startsWith(prefix))
                    .toList();
        }

        @Override
        public int insertIfAbsent(Long mediaId, String checkpointKey, String stage, String payload) {
            return rows.putIfAbsent(k(mediaId, checkpointKey),
                    new CheckpointRow(mediaId, checkpointKey, stage, payload)) == null ? 1 : 0;
        }

        @Override
        public void upsert(Long mediaId, String checkpointKey, String stage, String payload) {
            rows.put(k(mediaId, checkpointKey), new CheckpointRow(mediaId, checkpointKey, stage, payload));
        }

        @Override
        public void deleteByPrefix(Long mediaId, String prefix) {
            rows.entrySet().removeIf(e -> e.getValue().mediaId().equals(mediaId)
                    && e.getValue().checkpointKey().startsWith(prefix));
        }

        @Override
        public void delete(Long mediaId, String checkpointKey) {
            rows.remove(k(mediaId, checkpointKey));
        }

        @Override
        public void deleteByMediaId(Long mediaId) {
            rows.entrySet().removeIf(e -> e.getValue().mediaId().equals(mediaId));
        }
    }
}
