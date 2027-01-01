package com.example.server.service;

import com.example.server.dto.AgentState;
import com.example.server.dto.AnalysisMode;
import com.example.server.dto.AnalysisResult;
import com.example.server.dto.AnalysisRunRecord;
import com.example.server.dto.AnalysisTaskMsg;
import com.example.server.dto.TaskStage;
import com.example.server.dto.TaskStatus;
import com.example.server.dto.VideoContext;
import com.example.server.repository.AgentCheckpointRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/** SSE_RECONNECT: 状态快照优先级、修订隐藏旧终态、丢失 activeKey 仍保持 PROCESSING。 */
class AnalysisStatusServiceTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private CheckpointContractTest.InMemoryCheckpointMapper db;
    private AgentCheckpointService checkpoints;
    private AnalysisDispatchService dispatch;
    private AnalysisStatusService statusService;

    @BeforeEach
    void setUp() {
        db = new CheckpointContractTest.InMemoryCheckpointMapper();
        checkpoints = new AgentCheckpointService(null, mapper, new AgentCheckpointRepository(null, mapper, db));
        dispatch = mock(AnalysisDispatchService.class);
        when(dispatch.isActive(anyLong(), anyString(), any())).thenReturn(false);
        statusService = new AnalysisStatusService(checkpoints, dispatch);
    }

    @Test
    void pendingHidesFinal() {
        String hash = "a".repeat(32);
        String goal = "核验场地";
        VideoContext ctx = new VideoContext("local://v", goal,
                List.of(new VideoContext.VideoSegment(0, 60_000, "一号厅", List.of(), List.of())));
        checkpoints.saveContext(1L, ctx);

        // 先完成第一代 START_ANALYSIS，使 goal:{digest}:result 已存在旧结果。
        AnalysisTaskMsg start = new AnalysisTaskMsg(
                1L, AnalysisTaskMsg.START_ANALYSIS, hash, goal, AnalysisMode.GENERAL.name(), "m-1", null);
        checkpoints.reserve(start, null, System.currentTimeMillis() + 5_000L);
        var claim = checkpoints.claim(start, System.currentTimeMillis() + 5_000L);
        AgentState oldCompleted = new AgentState(goal, new AgentState.AgentPlan(goal, List.of("t1")),
                new AnalysisResult("旧报告", List.of("旧结论"),
                        List.of(new AnalysisResult.Evidence(0, "ASR", "一号厅", "旧结论")), List.of(), List.of()),
                new AgentState.CriticResult(true, List.of(), List.of(), List.of(), List.of(), "NONE"),
                1, List.of(), List.of(0),
                new AgentState.DraftMeta("m-1", null, 1L, ctx.fingerprint(), List.of(0)));
        checkpoints.finish(claim.token(), oldCompleted, Map.of("traceId", "t1"), null, null);
        assertEquals(TaskStatus.State.COMPLETED, statusService.snapshot(1L, goal, AnalysisMode.GENERAL).state());

        // 发起业务修订（尚未被消费者 claim）：旧结果仍保留在 DB 中，但 snapshot() 必须返回 QUEUED / REVISION_PENDING！
        AnalysisTaskMsg rev = new AnalysisTaskMsg(
                1L, AnalysisTaskMsg.REVISE_ANALYSIS, hash, goal, AnalysisMode.GENERAL.name(), "m-2", "rev-2");
        assertTrue(checkpoints.reserve(rev, new AgentState.AgentPlan(goal, List.of("新任务")),
                System.currentTimeMillis() + 5_000L).accepted());

        TaskStatus snap = statusService.snapshot(1L, goal, AnalysisMode.GENERAL);
        assertEquals(TaskStatus.State.QUEUED, snap.state());
        assertEquals(TaskStage.REVISION_PENDING, snap.stage());
        assertEquals("m-2", snap.messageId());
        assertEquals("rev-2", snap.revisionId());
        assertNull(snap.result());
        // 确认旧结果在消费者接手前依然完整保留。
        assertNotNull(checkpoints.loadResultDb(1L, goal, AnalysisMode.GENERAL));
    }

    @Test
    void lostActiveStillProcessing() {
        String hash = "a".repeat(32);
        String goal = "核验场地";
        VideoContext ctx = new VideoContext("local://v", goal,
                List.of(new VideoContext.VideoSegment(0, 60_000, "一号厅", List.of(), List.of())));
        checkpoints.saveContext(2L, ctx);

        AnalysisTaskMsg start = new AnalysisTaskMsg(
                2L, AnalysisTaskMsg.START_ANALYSIS, hash, goal, AnalysisMode.GENERAL.name(), "m-proc", null);
        checkpoints.reserve(start, null, System.currentTimeMillis() + 5_000L);
        var claim = checkpoints.claim(start, System.currentTimeMillis() + 5_000L);
        AgentState draft = new AgentState(goal, new AgentState.AgentPlan(goal, List.of("t1")),
                new AnalysisResult("草稿", List.of("结论"),
                        List.of(new AnalysisResult.Evidence(0, "ASR", "一号厅", "结论")), List.of(), List.of()),
                null, 1, List.of(), List.of(0),
                new AgentState.DraftMeta("m-proc", null, 1L, ctx.fingerprint(), List.of(0)));
        checkpoints.saveExecutionState(claim.token(), draft, Map.of("traceId", "t-proc"));

        // Redis activeKey 已丢失/过期（dispatch.isActive 返回 false），但 DB 停在 EXECUTOR_COMPLETED：
        // 必须仍返回 PROCESSING 且文案为“Executor 草稿已保存，等待 Critic 核验”，绝不回退成 NOT_STARTED。
        TaskStatus snap = statusService.snapshot(2L, goal, AnalysisMode.GENERAL);
        assertEquals(TaskStatus.State.PROCESSING, snap.state());
        assertEquals(TaskStage.EXECUTOR_COMPLETED, snap.stage());
        assertEquals("Executor 草稿已保存，等待 Critic 核验", snap.message());
        assertEquals("m-proc", snap.messageId());
        assertNotNull(snap.seq());

        // 临时失败进入 RETRYING 且缺少 Redis activeKey 时也必须返回 PROCESSING。
        checkpoints.recordTransientFailure(claim.token(), 3, System.currentTimeMillis() + 5_000L, Map.of());
        TaskStatus retrySnap = statusService.snapshot(2L, goal, AnalysisMode.GENERAL);
        assertEquals(TaskStatus.State.PROCESSING, retrySnap.state());
        assertEquals(TaskStage.RETRYING, retrySnap.stage());
        assertTrue(retrySnap.seq() > snap.seq());
    }
}
