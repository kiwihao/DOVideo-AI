package com.example.server.service;

import com.example.server.dto.AgentState;
import com.example.server.dto.AgentState.AgentPlan;
import com.example.server.dto.AgentState.CriticResult;
import com.example.server.dto.AgentState.DraftMeta;
import com.example.server.dto.AnalysisMode;
import com.example.server.dto.AnalysisResult;
import com.example.server.dto.AnalysisRunRecord;
import com.example.server.dto.AnalysisRunRecord.RunToken;
import com.example.server.dto.AnalysisTaskMsg;
import com.example.server.dto.TaskStage;
import com.example.server.dto.VideoContext;
import com.example.server.dto.VideoContext.VideoSegment;
import com.example.server.repository.AgentCheckpointRepository;
import com.example.server.utils.DeepSeekUtils;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/** UNIT_MOCK: 恢复路径上的上下文漂移、缺元数据草稿、非法下标、计划绑定、Critic CAS 与终态直通。 */
class AgentLoopRecoveryTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private CheckpointContractTest.InMemoryCheckpointMapper db;
    private AgentCheckpointService checkpoints;
    private AgentTelemetry telemetry;
    private DeepSeekUtils model;
    private LongVideoContextService contexts;
    private TaskEventService events;
    private AgentLoopService loop;

    private final VideoSegment seg0 = new VideoSegment(0, 60_000, "路演在一号厅。", List.of(), List.of());
    private final VideoSegment seg1 = new VideoSegment(60_000, 120_000, "改为三号厅。", List.of("三号厅"), List.of());
    private final VideoContext full = new VideoContext("local://v", "核对场地", List.of(seg0, seg1));
    private final AgentPlan plan = new AgentPlan("核对场地", List.of("确认路演场地"));
    private final AnalysisResult draftResult = new AnalysisResult("报告", List.of("在一号厅"),
            List.of(new AnalysisResult.Evidence(0, "ASR", "路演在一号厅", "在一号厅")), List.of(), List.of());

    @BeforeEach
    void setUp() {
        db = new CheckpointContractTest.InMemoryCheckpointMapper();
        checkpoints = new AgentCheckpointService(null, mapper, new AgentCheckpointRepository(null, mapper, db));
        telemetry = new AgentTelemetry(null, mapper, checkpoints);
        model = mock(DeepSeekUtils.class);
        contexts = spy(new LongVideoContextService(telemetry, null, null, null));
        events = mock(TaskEventService.class);
        loop = new AgentLoopService(model, contexts, checkpoints, telemetry,
                new EvidenceVerificationService(), events, 2, 120_000, 50_000, 0);
    }

    private RunToken claimFresh(VideoContext ctx, String msgId) {
        checkpoints.saveContext(1L, ctx);
        AnalysisTaskMsg msg = new AnalysisTaskMsg(
                1L, AnalysisTaskMsg.START_ANALYSIS, "a".repeat(32), ctx.userGoal(), AnalysisMode.GENERAL.name(), msgId, null);
        checkpoints.reserve(msg, null, System.currentTimeMillis() + 5_000L);
        RunToken token = checkpoints.claim(msg, System.currentTimeMillis() + 5_000L).token();
        telemetry.openOrResume(token);
        return token;
    }

    @Test
    void sameCountDrift() {
        RunToken token = claimFresh(full, "m-drift");
        AgentState draft = new AgentState(full.userGoal(), plan, draftResult, null, 1, List.of(), List.of(0),
                new DraftMeta("m-drift", null, 1L, full.fingerprint(), List.of(0)));
        checkpoints.saveExecutionState(token, draft, telemetry.snapshotCurrent());

        // 同片段数（2段）但第 0 段转写内容改变，ctx1 指纹必须命中差异并在调用模型前终止。
        VideoContext mutated = new VideoContext("local://v", "核对场地", List.of(
                new VideoSegment(0, 60_000, "路演在二号厅。", List.of(), List.of()), seg1));
        checkpoints.saveContext(1L, mutated);

        AgentCheckpointService.ContextChangedException ex = assertThrows(
                AgentCheckpointService.ContextChangedException.class,
                () -> loop.runWithToken(token, mutated, null));
        assertEquals(full.fingerprint(), ex.expectedVersion());
        assertEquals(mutated.fingerprint(), ex.actualVersion());
        verifyNoInteractions(model);
        telemetry.clear();
    }

    @Test
    void missingLegacyMeta() {
        RunToken token = claimFresh(full, "m-legacy");
        AgentState legacyDraft = new AgentState(full.userGoal(), plan, draftResult, null, 1, List.of(), List.of(0));
        checkpoints.saveExecutionState(1L, legacyDraft, AnalysisMode.GENERAL);

        assertThrows(AgentCheckpointService.UnverifiedDraftException.class,
                () -> loop.runWithToken(token, full, null));
        verifyNoInteractions(model);
        telemetry.clear();
    }

    @Test
    void invalidIndices() {
        RunToken token = claimFresh(full, "m-bad-idx");
        // 非升序重复下标 [1, 0] 必须在调用模型前被拒绝。
        AgentState badDraft = new AgentState(full.userGoal(), plan, draftResult, null, 1, List.of(), List.of(1, 0),
                new DraftMeta("m-bad-idx", null, 1L, full.fingerprint(), List.of(1, 0)));
        checkpoints.saveExecutionState(token, badDraft, telemetry.snapshotCurrent());

        assertThrows(AgentCheckpointService.UnverifiedDraftException.class,
                () -> loop.runWithToken(token, full, null));
        verifyNoInteractions(model);
        telemetry.clear();
    }

    @Test
    void savedPlanWins() {
        RunToken token = claimFresh(full, "m-saved-plan");
        AgentState draft = new AgentState(full.userGoal(), plan, draftResult, null, 1, List.of(), List.of(0),
                new DraftMeta("m-saved-plan", null, 1L, full.fingerprint(), List.of(0)));
        checkpoints.saveExecutionState(token, draft, telemetry.snapshotCurrent());

        // 独立 plan 行被改写成不同计划：恢复时必须坚持草稿自带的 plan，且跳过检索/Planner/回退的 PLAN_COMPLETED。
        checkpoints.savePlan(1L, full.userGoal(), AnalysisMode.GENERAL,
                new AgentPlan("被替换的计划", List.of("不相干任务")));
        when(model.critique(any(), any(), any(), anyString()))
                .thenReturn(new CriticResult(true, List.of(), List.of(), List.of(), List.of(), "NONE"));

        AgentState finished = loop.runWithToken(token, full, null);
        assertEquals(plan, finished.plan());
        verify(model).critique(eq(new VideoContext("local://v", "核对场地", List.of(seg0))), eq(plan), eq(draftResult), eq(""));
        verify(model, never()).plan(any(), anyString());
        verify(model, never()).execute(any(), any(), any(), anyString());
        verify(contexts, never()).selectRelevant(any(), any());
        verify(events, never()).publishAnalysis(anyLong(), anyString(), any(), any(), eq(TaskStage.PLAN_COMPLETED));
        telemetry.clear();
    }

    @Test
    void criticCas() {
        RunToken token = claimFresh(full, "m-cas");
        AgentState draft = new AgentState(full.userGoal(), plan, draftResult, null, 1, List.of(), List.of(0),
                new DraftMeta("m-cas", null, 1L, full.fingerprint(), List.of(0)));
        checkpoints.saveExecutionState(token, draft, telemetry.snapshotCurrent());

        AgentState reviewed = new AgentState(full.userGoal(), plan, draftResult,
                new CriticResult(true, List.of(), List.of(), List.of(), List.of(), "NONE"),
                1, List.of(), List.of(0), draft.meta());
        // 版本号不匹配 -> CAS 失败。
        assertThrows(AgentCheckpointService.CriticCasException.class,
                () -> checkpoints.saveCriticState(token, 2L, reviewed, Map.of()));
        // 正确版本写入一次成功，二次重复审查同一草稿 -> CAS 失败（stored.critique != null）。
        checkpoints.saveCriticState(token, 1L, reviewed, Map.of());
        assertThrows(AgentCheckpointService.CriticCasException.class,
                () -> checkpoints.saveCriticState(token, 1L, reviewed, Map.of()));
        telemetry.clear();
    }

    @Test
    void retrySelectionVsDraft() {
        RunToken token = claimFresh(full, "m-sel");
        doReturn(new VideoContext("local://v", "核对场地", List.of(seg0))).when(contexts).selectRelevant(1L, full);
        when(model.plan(any(), anyString())).thenReturn(plan);
        AnalysisResult secondResult = new AnalysisResult("报告", List.of("在三号厅"),
                List.of(new AnalysisResult.Evidence(60_000, "ASR", "改为三号厅", "在三号厅")), List.of(), List.of());
        when(model.execute(any(), any(), isNull(), anyString())).thenReturn(draftResult);
        when(model.execute(any(), any(), any(), anyString(), any())).thenReturn(secondResult);
        // 第 1 轮触发时间戳补检加载 seg1，但第 1 轮 Critic 落盘时 draftIndices 保留 [0]，segmentIndices 指向下一轮 [0, 1]。
        when(model.critique(any(), any(), any(), anyString()))
                .thenReturn(new CriticResult(false, List.of(), List.of(), List.of("在一号厅"), List.of(60_000L), "MISSING_FACT"))
                .thenAnswer(inv -> {
                    // 进入第 2 轮 Critic 时，此时保存的 draft2 meta 应为 draftVersion=2, draftIndices=[0, 1]。
                    return new CriticResult(true, List.of(), List.of(), List.of(), List.of(), "NONE");
                });

        AgentState done = loop.runWithToken(token, full, null);
        assertEquals(2, done.round());
        assertEquals(2L, done.meta().draftVersion());
        assertEquals(List.of(0, 1), done.meta().draftIndices());
        assertEquals(List.of("S0.A"), done.decisions().get(0).selectedIds());
        assertEquals(List.of("S1.A", "S1.O0"), done.decisions().get(0).addedIds());
        assertEquals(List.of("S0.A", "S1.A", "S1.O0"), done.decisions().get(1).selectedIds());
        telemetry.clear();
    }

    @Test
    void terminalResume() {
        RunToken token = claimFresh(full, "m-term");
        AgentState draft = new AgentState(full.userGoal(), plan, draftResult, null, 1, List.of(), List.of(0),
                new DraftMeta("m-term", null, 1L, full.fingerprint(), List.of(0)));
        checkpoints.saveExecutionState(token, draft, telemetry.snapshotCurrent());
        AgentState passed = new AgentState(full.userGoal(), plan, draftResult,
                new CriticResult(true, List.of(), List.of(), List.of(), List.of(), "NONE"),
                1, List.of(new AgentState.Decision(1, "PASSED", "STOP", "PASSED", List.of(), "",
                List.of("S0.A"), List.of(), 1, 1000, 49000, null, 3)),
                List.of(0), draft.meta());
        checkpoints.saveCriticState(token, 1L, passed, telemetry.snapshotCurrent());

        AgentState resumed = loop.runWithToken(token, full, null);
        assertEquals(passed, resumed);
        verifyNoInteractions(model);
        assertEquals(1L, ((Map<?, ?>) telemetry.snapshotCurrent().get("counters")).get("terminalCheckpointHits"));
        telemetry.clear();
    }

    @Test
    void draftIdentityAndOriginalEvidenceValidation() {
        // 1) 草稿 messageId 与当前 RunToken 不匹配 -> 零模型调用拒绝为 UNVERIFIED_DRAFT。
        RunToken token1 = claimFresh(full, "m-id-check");
        AgentState foreignDraft = new AgentState(full.userGoal(), plan, draftResult, null, 1, List.of(), List.of(0),
                new DraftMeta("m-other", null, 1L, full.fingerprint(), List.of(0), List.of("S0.A")));
        checkpoints.saveExecutionState(1L, foreignDraft, AnalysisMode.GENERAL);
        assertThrows(AgentCheckpointService.UnverifiedDraftException.class,
                () -> loop.runWithToken(token1, full, null));
        verifyNoInteractions(model);
        telemetry.clear();

        // 2) 未审 v2 草稿 draftIndices 为空但 segmentIndices 非空 -> 绝不回退到 segmentIndices，拒绝为 UNVERIFIED_DRAFT。
        RunToken token2 = claimFresh(new VideoContext("local://v2", "核对v2空下标", List.of(seg0, seg1)), "m-v2-empty");
        AgentState emptyDraftIdx = new AgentState("核对v2空下标", plan, draftResult, null, 2, List.of(), List.of(0, 1),
                new DraftMeta("m-v2-empty", null, 2L,
                        new VideoContext("local://v2", "核对v2空下标", List.of(seg0, seg1)).fingerprint(),
                        List.of(), List.of("S0.A")));
        checkpoints.saveExecutionState(token2, emptyDraftIdx, telemetry.snapshotCurrent());
        assertThrows(AgentCheckpointService.UnverifiedDraftException.class,
                () -> loop.runWithToken(token2, new VideoContext("local://v2", "核对v2空下标", List.of(seg0, seg1)), null));
        verifyNoInteractions(model);
        telemetry.clear();

        // 3) 草稿 draftSelectedIds 被篡改与 draftIndices 还原切片不匹配 -> 零模型调用拒绝为 UNVERIFIED_DRAFT。
        VideoContext ctx3 = new VideoContext("local://v3", "核对篡改ID", List.of(seg0, seg1));
        RunToken token3 = claimFresh(ctx3, "m-id-mismatch");
        AgentState tampered = new AgentState("核对篡改ID", plan, draftResult, null, 1, List.of(), List.of(0),
                new DraftMeta("m-id-mismatch", null, 1L, ctx3.fingerprint(), List.of(0), List.of("S1.A", "S1.O0")));
        checkpoints.saveExecutionState(token3, tampered, telemetry.snapshotCurrent());
        assertThrows(AgentCheckpointService.UnverifiedDraftException.class,
                () -> loop.runWithToken(token3, ctx3, null));
        verifyNoInteractions(model);
        telemetry.clear();
    }

    @Test
    void sameGoalFollowUpNeverReadsOrMutatesActiveCheckpoints() {
        RunToken token = claimFresh(full, "m-active");
        AgentState activeDraft = new AgentState(full.userGoal(), plan, draftResult, null, 1, List.of(), List.of(0),
                new DraftMeta("m-active", null, 1L, full.fingerprint(), List.of(0), List.of("S0.A")));
        checkpoints.saveExecutionState(token, activeDraft, telemetry.snapshotCurrent());
        telemetry.clear();

        // 用与活跃任务完全相同的 (mediaId=1, goal="核对场地") 执行无状态追问：
        // 必须重新走自己的规划/生成而不读取、不改写 DB 里的活跃 plan/criticState/stage/result。
        AgentPlan followUpPlan = new AgentPlan(full.userGoal(), List.of("追问子任务"));
        AnalysisResult followUpResult = new AnalysisResult("追问回答", List.of("补充回答"),
                List.of(new AnalysisResult.Evidence(0, "ASR", "路演在一号厅", "补充回答")), List.of(), List.of());
        when(model.plan(any(), anyString())).thenReturn(followUpPlan);
        when(model.execute(any(), eq(followUpPlan), isNull(), anyString())).thenReturn(followUpResult);
        when(model.critique(any(), eq(followUpPlan), eq(followUpResult), anyString()))
                .thenReturn(new CriticResult(true, List.of(), List.of(), List.of(), List.of(), "NONE"));

        AgentState followUpState = loop.runStateless(1L, full, null);
        assertEquals("追问回答", followUpState.result().title());

        // 活跃分析任务的在途草稿、阶段与空结果行均完好无损。
        AgentState persistedDraft = checkpoints.loadCriticStateDb(1L, full.userGoal(), AnalysisMode.GENERAL);
        assertEquals("m-active", persistedDraft.meta().messageId());
        assertNull(persistedDraft.critique());
        assertNull(checkpoints.loadResultDb(1L, full.userGoal(), AnalysisMode.GENERAL));
        assertEquals(TaskStage.EXECUTOR_COMPLETED, checkpoints.loadStageDb(1L, full.userGoal(), AnalysisMode.GENERAL));
    }
}
