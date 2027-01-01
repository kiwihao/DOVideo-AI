package com.example.server.restart;

import com.example.server.dto.AgentState;
import com.example.server.dto.AnalysisMode;
import com.example.server.dto.AnalysisRunRecord;
import com.example.server.dto.AnalysisTaskMsg;
import com.example.server.dto.TaskStage;
import com.example.server.dto.TaskStatus;
import com.example.server.dto.VideoContext;
import com.example.server.entity.MediaFile;
import com.example.server.repository.AgentCheckpointRepository;
import com.example.server.service.AgentCheckpointService;
import com.example.server.service.AgentTelemetry;
import com.example.server.service.AnalysisStatusService;
import com.example.server.utils.AnalysisTaskKeys;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * ISOLATED_RESTART: 真实双 JVM 子进程崩溃与重启恢复集成测试。
 * 不依赖云端 API 或外部 Docker，验证草稿落盘后硬崩溃、Critic 接续、重审改写、
 * Critic 在途崩溃、上下文漂移拦截以及业务修订 vs MQ 重复消费边界，并输出 target/p1-restart/<case>.json。
 */
class IsolatedConsumerRestartTest {

    private static final Path ARTIFACT_DIR = Path.of("target", "p1-restart");
    private static final String CANONICAL_HASH = "a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4";

    @TempDir
    Path tempDir;

    @Test
    void pass() throws Exception {
        Path storeDir = tempDir.resolve("case-pass");
        FileBackedStore store = new FileBackedStore(storeDir);
        VideoContext ctx = sampleContext("核对路演场地");
        seedMediaAndContext(store, 101L, ctx);

        String messageId = "msg-pass-" + UUID.randomUUID();
        AnalysisTaskMsg msg = new AnalysisTaskMsg(
                101L, AnalysisTaskMsg.START_ANALYSIS, CANONICAL_HASH,
                "核对路演场地", AnalysisMode.GENERAL.name(), messageId, null);
        AgentCheckpointService checkpoints = checkpointService(store);
        assertTrue(checkpoints.reserve(msg, null, System.currentTimeMillis() + 60_000L).accepted());

        try (ScriptedModelServer server = new ScriptedModelServer(Scenario.PASS)) {
            WorkerRun runA = runWorker(storeDir, server.baseUrl(), msg, "AFTER_EXECUTOR_COMMIT", store.mapper());
            assertEquals(IsolatedConsumerWorkerMain.CRASH_EXIT_CODE, runA.exitCode(), runA.stderr());

            // 崩溃后状态：Executor 草稿已落盘，Critic 尚未发起任何请求。
            assertEquals(1, server.roleCount("PLANNER"));
            assertEquals(1, server.roleCount("EXECUTOR"));
            assertEquals(0, server.roleCount("CRITIC"));
            AgentState persistedDraft = checkpoints.loadCriticStateDb(101L, "核对路演场地", AnalysisMode.GENERAL);
            assertNotNull(persistedDraft);
            assertNull(persistedDraft.critique());
            assertEquals(1L, persistedDraft.meta().draftVersion());

            // 重启新进程 B，投递序列化后的同一条消息：直接从 Critic 接续，不重跑 Planner/Executor。
            WorkerRun runB = runWorker(storeDir, server.baseUrl(), msg, "NONE", store.mapper());
            assertEquals(0, runB.exitCode(), runB.stderr());
            assertNotEquals(runA.pid(), runB.pid());

            assertEquals(1, server.roleCount("PLANNER"));
            assertEquals(1, server.roleCount("EXECUTOR"));
            assertEquals(1, server.roleCount("CRITIC"));

            AnalysisRunRecord head = checkpoints.loadRun(101L, "核对路演场地", AnalysisMode.GENERAL);
            assertEquals(AnalysisRunRecord.Phase.COMPLETED, head.phase());
            assertEquals(messageId, head.messageId());
            AgentState finalState = checkpoints.loadResultDb(101L, "核对路演场地", AnalysisMode.GENERAL);
            assertEquals(1, finalState.round());
            assertEquals(1L, finalState.meta().draftVersion());
            assertEquals(persistedDraft.meta().draftIndices(), finalState.meta().draftIndices());
            assertTrue(finalState.critique().passed());

            Map<String, Object> trace = new AgentTelemetry(null, store.mapper(), checkpoints)
                    .latest(101L, "核对路演场地", AnalysisMode.GENERAL);
            assertEquals(1L, ((Number) trace.get("criticCheckpointResumes")).longValue());
            assertEquals(3L, ((Number) trace.get("cumulativeModelCalls")).longValue());
            assertEquals(messageId, trace.get("messageId"));
            assertEquals(0, store.listFailedTasks().size());

            // 进程 B 绝不发出回退的 PLAN_COMPLETED 事件。
            List<FileBackedStore.RecordedEvent> events = store.readEvents();
            assertFalse(events.stream().anyMatch(e -> e.pid() == runB.pid() && "PLAN_COMPLETED".equals(e.stage())));

            writeArtifact("pass", store, server, List.of(runA, runB), "AFTER_EXECUTOR_COMMIT",
                    101L, "核对路演场地", AnalysisMode.GENERAL, trace, head,
                    Map.of("plannerCalls", 1, "executorCalls", 1, "criticCalls", 1, "criticCheckpointResumes", 1));
        }
    }

    @Test
    void failRewritePass() throws Exception {
        Path storeDir = tempDir.resolve("case-fail-rewrite-pass");
        FileBackedStore store = new FileBackedStore(storeDir);
        VideoContext ctx = sampleContext("核对路演场地");
        seedMediaAndContext(store, 102L, ctx);

        String messageId = "msg-rewrite-" + UUID.randomUUID();
        AnalysisTaskMsg msg = new AnalysisTaskMsg(
                102L, AnalysisTaskMsg.START_ANALYSIS, CANONICAL_HASH,
                "核对路演场地", AnalysisMode.GENERAL.name(), messageId, null);
        AgentCheckpointService checkpoints = checkpointService(store);
        assertTrue(checkpoints.reserve(msg, null, System.currentTimeMillis() + 60_000L).accepted());

        try (ScriptedModelServer server = new ScriptedModelServer(Scenario.FAIL_REWRITE_PASS)) {
            WorkerRun runA = runWorker(storeDir, server.baseUrl(), msg, "AFTER_EXECUTOR_COMMIT", store.mapper());
            assertEquals(IsolatedConsumerWorkerMain.CRASH_EXIT_CODE, runA.exitCode(), runA.stderr());
            assertEquals(1, server.roleCount("PLANNER"));
            assertEquals(1, server.roleCount("EXECUTOR"));
            assertEquals(0, server.roleCount("CRITIC"));

            WorkerRun runB = runWorker(storeDir, server.baseUrl(), msg, "NONE", store.mapper());
            assertEquals(0, runB.exitCode(), runB.stderr());
            assertNotEquals(runA.pid(), runB.pid());

            // 1 次 Planner + 1 次崩溃前 E1 + 1 次恢复后 C1(失败) + 1 次 E2 + 1 次 C2(通过) = 1/2/2。
            assertEquals(1, server.roleCount("PLANNER"));
            assertEquals(2, server.roleCount("EXECUTOR"));
            assertEquals(2, server.roleCount("CRITIC"));

            AgentState finalState = checkpoints.loadResultDb(102L, "核对路演场地", AnalysisMode.GENERAL);
            assertEquals(2, finalState.round());
            assertEquals(2L, finalState.meta().draftVersion());
            assertTrue(finalState.critique().passed());
            assertEquals(2, finalState.decisions().size());
            assertEquals("REWRITE", finalState.decisions().get(0).action());
            assertEquals("PASSED", finalState.decisions().get(1).stopReason());

            Map<String, Object> trace = new AgentTelemetry(null, store.mapper(), checkpoints)
                    .latest(102L, "核对路演场地", AnalysisMode.GENERAL);
            assertEquals(1L, ((Number) trace.get("criticCheckpointResumes")).longValue());
            assertEquals(5L, ((Number) trace.get("cumulativeModelCalls")).longValue());
            assertEquals(0, store.listFailedTasks().size());

            writeArtifact("fail-rewrite-pass", store, server, List.of(runA, runB), "AFTER_EXECUTOR_COMMIT",
                    102L, "核对路演场地", AnalysisMode.GENERAL, trace,
                    checkpoints.loadRun(102L, "核对路演场地", AnalysisMode.GENERAL),
                    Map.of("plannerCalls", 1, "executorCalls", 2, "criticCalls", 2, "draftVersions", List.of(1, 2)));
        }
    }

    @Test
    void killInCritic() throws Exception {
        Path storeDir = tempDir.resolve("case-kill-in-critic");
        FileBackedStore store = new FileBackedStore(storeDir);
        VideoContext ctx = sampleContext("核对路演场地");
        seedMediaAndContext(store, 103L, ctx);

        String messageId = "msg-incritic-" + UUID.randomUUID();
        AnalysisTaskMsg msg = new AnalysisTaskMsg(
                103L, AnalysisTaskMsg.START_ANALYSIS, CANONICAL_HASH,
                "核对路演场地", AnalysisMode.GENERAL.name(), messageId, null);
        AgentCheckpointService checkpoints = checkpointService(store);
        assertTrue(checkpoints.reserve(msg, null, System.currentTimeMillis() + 60_000L).accepted());

        try (ScriptedModelServer server = new ScriptedModelServer(Scenario.HOLD_FIRST_CRITIC)) {
            Path msgFile = storeDir.resolve("msg-in-critic.json");
            store.mapper().writeValue(msgFile.toFile(), msg);
            Path pidFileA = storeDir.resolve("pid-a.txt");
            Process procA = startWorkerProcess(storeDir, server.baseUrl(), msgFile, "NONE", pidFileA);

            assertTrue(server.awaitFirstCriticStarted(15, TimeUnit.SECONDS), "Process A should reach Critic HTTP call");
            long pidA = Long.parseLong(Files.readString(pidFileA).trim());
            // 在 Critic HTTP 请求已发出但未响应时强杀进程 A，记录操作系统实际退出码。
            procA.destroyForcibly();
            assertTrue(procA.waitFor(10, TimeUnit.SECONDS));
            int actualExitA = procA.exitValue();
            assertNotEquals(0, actualExitA, "Forcibly killed process A must exit non-zero");
            server.releaseHeldCritic();

            assertEquals(1, server.roleCount("PLANNER"));
            assertEquals(1, server.roleCount("EXECUTOR"));
            assertEquals(1, server.roleCount("CRITIC"));

            // 进程 B 接管：允许发出第 2 次 Critic（因为第 1 次在途结果未知），但绝不重跑第 1 轮 Executor！
            WorkerRun runB = runWorker(storeDir, server.baseUrl(), msg, "NONE", store.mapper());
            assertEquals(0, runB.exitCode(), runB.stderr());
            assertNotEquals(pidA, runB.pid());

            assertEquals(1, server.roleCount("PLANNER"));
            assertEquals(1, server.roleCount("EXECUTOR"));
            assertEquals(2, server.roleCount("CRITIC"));

            Map<String, Object> trace = new AgentTelemetry(null, store.mapper(), checkpoints)
                    .latest(103L, "核对路演场地", AnalysisMode.GENERAL);
            assertEquals(1L, ((Number) trace.get("criticCheckpointResumes")).longValue());
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> timeline = (List<Map<String, Object>>) trace.get("timeline");
            assertTrue(timeline.stream().anyMatch(ev ->
                    "CRITIC".equals(ev.get("stage")) && "UNKNOWN".equals(ev.get("outcome"))));
            assertEquals(0, store.listFailedTasks().size());
            assertEquals(0, store.readDlqSends().size(), "Zero DLQ MQ sends expected");

            WorkerRun runA = new WorkerRun(pidA, actualExitA, "", "forcibly killed in Critic");
            writeArtifact("kill-in-critic", store, server, List.of(runA, runB), "IN_CRITIC_IN_FLIGHT",
                    103L, "核对路演场地", AnalysisMode.GENERAL, trace,
                    checkpoints.loadRun(103L, "核对路演场地", AnalysisMode.GENERAL),
                    Map.of("plannerCalls", 1, "executorCalls", 1, "criticCalls", 2,
                            "inFlightMarkedUnknown", true, "dlqSendCount", store.readDlqSends().size()));
        }
    }

    @Test
    void changedContext() throws Exception {
        Path storeDir = tempDir.resolve("case-changed-context");
        FileBackedStore store = new FileBackedStore(storeDir);
        VideoContext original = sampleContext("核对路演场地");
        seedMediaAndContext(store, 104L, original);

        String messageId = "msg-drift-" + UUID.randomUUID();
        AnalysisTaskMsg msg = new AnalysisTaskMsg(
                104L, AnalysisTaskMsg.START_ANALYSIS, CANONICAL_HASH,
                "核对路演场地", AnalysisMode.GENERAL.name(), messageId, null);
        AgentCheckpointService checkpoints = checkpointService(store);
        assertTrue(checkpoints.reserve(msg, null, System.currentTimeMillis() + 60_000L).accepted());

        try (ScriptedModelServer server = new ScriptedModelServer(Scenario.PASS)) {
            WorkerRun runA = runWorker(storeDir, server.baseUrl(), msg, "AFTER_EXECUTOR_COMMIT", store.mapper());
            assertEquals(IsolatedConsumerWorkerMain.CRASH_EXIT_CODE, runA.exitCode(), runA.stderr());
            int callsBeforeRestart = server.journal().size();
            assertEquals(2, callsBeforeRestart);

            // 崩溃后同段数修改上下文内容：重启进程 B 必须在调用任何模型之前拦截并标记 CONTEXT_CHANGED。
            VideoContext mutated = new VideoContext("local://v104", "核对路演场地", List.of(
                    new VideoContext.VideoSegment(0, 60_000, "路演临时改为二号厅。", List.of(), List.of()),
                    new VideoContext.VideoSegment(60_000, 120_000, "时间不变。", List.of(), List.of())));
            checkpoints.saveContext(104L, mutated);

            WorkerRun runB = runWorker(storeDir, server.baseUrl(), msg, "NONE", store.mapper());
            assertEquals(0, runB.exitCode(), runB.stderr());
            assertEquals(callsBeforeRestart, server.journal().size(), "Process B must make zero model calls on context drift");

            AnalysisStatusService statusService = new AnalysisStatusService(checkpoints, null);
            TaskStatus snap = statusService.snapshot(104L, "核对路演场地", AnalysisMode.GENERAL);
            assertEquals(TaskStatus.State.FAILED, snap.state());
            assertEquals(TaskStage.CONTEXT_CHANGED, snap.stage());

            AnalysisRunRecord head = checkpoints.loadRun(104L, "核对路演场地", AnalysisMode.GENERAL);
            assertEquals(AnalysisRunRecord.Phase.CONTEXT_CHANGED, head.phase());
            assertTrue(head.errorDetail().contains(original.fingerprint()));
            assertTrue(head.errorDetail().contains(mutated.fingerprint()));
            assertEquals(0, store.listFailedTasks().size(), "Context drift should not enter generic DLQ ledger");
            assertEquals(0, store.readDlqSends().size(), "Context drift must produce zero DLQ MQ sends");

            Map<String, Object> trace = new AgentTelemetry(null, store.mapper(), checkpoints)
                    .latest(104L, "核对路演场地", AnalysisMode.GENERAL);
            List<?> attempts = (List<?>) trace.get("attempts");
            assertEquals(2, attempts.size());
            assertEquals("INTERRUPTED", ((Map<?, ?>) attempts.get(0)).get("status"));
            assertEquals("FAILED", ((Map<?, ?>) attempts.get(1)).get("status"));
            writeArtifact("changed-context", store, server, List.of(runA, runB), "AFTER_EXECUTOR_COMMIT_WITH_DRIFT",
                    104L, "核对路演场地", AnalysisMode.GENERAL, trace, head,
                    Map.of("processBModelCalls", 0, "terminalPhase", "CONTEXT_CHANGED", "dlqCount", 0));
        }
    }

    @Test
    void duplicateThenNewRevision() throws Exception {
        Path storeDir = tempDir.resolve("case-dup-then-revision");
        FileBackedStore store = new FileBackedStore(storeDir);
        VideoContext ctx = sampleContext("核对路演场地");
        seedMediaAndContext(store, 105L, ctx);

        AgentCheckpointService checkpoints = checkpointService(store);
        AnalysisStatusService statusService = new AnalysisStatusService(checkpoints, null);

        String startMsgId = "msg-start-" + UUID.randomUUID();
        AnalysisTaskMsg startMsg = new AnalysisTaskMsg(
                105L, AnalysisTaskMsg.START_ANALYSIS, CANONICAL_HASH,
                "核对路演场地", AnalysisMode.GENERAL.name(), startMsgId, null);
        assertTrue(checkpoints.reserve(startMsg, null, System.currentTimeMillis() + 60_000L).accepted());

        try (ScriptedModelServer server = new ScriptedModelServer(Scenario.PASS)) {
            // 1) 初次 START 完成。
            WorkerRun startRun = runWorker(storeDir, server.baseUrl(), startMsg, "NONE", store.mapper());
            assertEquals(0, startRun.exitCode(), startRun.stderr());
            assertEquals(3, server.journal().size());

            // 2) MQ 重复投递同一 START 消息 -> ACK-only，0 模型调用。
            WorkerRun dupStartRun = runWorker(storeDir, server.baseUrl(), startMsg, "NONE", store.mapper());
            assertEquals(0, dupStartRun.exitCode(), dupStartRun.stderr());
            assertEquals(3, server.journal().size());

            // 3) 发起新业务修订（新 messageId + 新 revisionId）：状态快照必须立即隐藏旧 COMPLETED 返回 QUEUED/REVISION_PENDING。
            String revMsgId = "msg-rev-" + UUID.randomUUID();
            String revId = "rev-" + UUID.randomUUID();
            AnalysisTaskMsg revMsg = new AnalysisTaskMsg(
                    105L, AnalysisTaskMsg.REVISE_ANALYSIS, CANONICAL_HASH,
                    "核对路演场地", AnalysisMode.GENERAL.name(), revMsgId, revId);
            AgentState.AgentPlan customPlan = new AgentState.AgentPlan("核对路演场地", List.of("仅核对最终路演场地"));
            assertTrue(checkpoints.reserve(revMsg, customPlan, System.currentTimeMillis() + 60_000L).accepted());
            TaskStatus pendingSnap = statusService.snapshot(105L, "核对路演场地", AnalysisMode.GENERAL);
            assertEquals(TaskStatus.State.QUEUED, pendingSnap.state());
            assertEquals(TaskStage.REVISION_PENDING, pendingSnap.stage());

            // 4) 修订消费在 Executor 草稿落盘后硬崩溃；重投同一 REVISE_ANALYSIS 时不重清修订草稿、从 Critic 接续完成。
            WorkerRun revRunA = runWorker(storeDir, server.baseUrl(), revMsg, "AFTER_EXECUTOR_COMMIT", store.mapper());
            assertEquals(IsolatedConsumerWorkerMain.CRASH_EXIT_CODE, revRunA.exitCode(), revRunA.stderr());
            assertEquals(4, server.journal().size(), "Revision with custom plan runs 1 Executor before crash");

            WorkerRun revRunB = runWorker(storeDir, server.baseUrl(), revMsg, "NONE", store.mapper());
            assertEquals(0, revRunB.exitCode(), revRunB.stderr());
            assertEquals(5, server.journal().size(), "Resumed revision runs only 1 Critic");

            // 5) 修订完成后 MQ 再次重投旧 REVISE_ANALYSIS -> ACK-only，0 模型调用，绝不误进 DLQ。
            WorkerRun dupRevRun = runWorker(storeDir, server.baseUrl(), revMsg, "NONE", store.mapper());
            assertEquals(0, dupRevRun.exitCode(), dupRevRun.stderr());
            assertEquals(5, server.journal().size());
            assertEquals(0, store.listFailedTasks().size());

            AnalysisRunRecord head = checkpoints.loadRun(105L, "核对路演场地", AnalysisMode.GENERAL);
            assertEquals(AnalysisRunRecord.Phase.COMPLETED, head.phase());
            assertEquals(revMsgId, head.messageId());
            assertEquals(revId, head.revisionId());
            assertTrue(head.fulfilledRevisionIds().contains(revId));

            Map<String, Object> trace = new AgentTelemetry(null, store.mapper(), checkpoints)
                    .latest(105L, "核对路演场地", AnalysisMode.GENERAL);
            assertEquals(1L, ((Number) trace.get("criticCheckpointResumes")).longValue());

            writeArtifact("duplicate-then-new-revision", store, server,
                    List.of(startRun, dupStartRun, revRunA, revRunB, dupRevRun),
                    "REVISION_AFTER_EXECUTOR_COMMIT_AND_DUPLICATES",
                    105L, "核对路演场地", AnalysisMode.GENERAL, trace, head,
                    Map.of("totalCalls", 5, "dupStartAddedCalls", 0, "dupRevisionAddedCalls", 0,
                            "revisionExecutorCalls", 1, "revisionResumes", 1, "dlqCount", 0));
        }
    }

    private VideoContext sampleContext(String goal) {
        return new VideoContext("local://v", goal, List.of(
                new VideoContext.VideoSegment(0, 60_000, "周六上午十点在一号厅路演。", List.of("一号厅路演"), List.of()),
                new VideoContext.VideoSegment(60_000, 120_000, "时间不变。", List.of(), List.of())));
    }

    private void seedMediaAndContext(FileBackedStore store, Long mediaId, VideoContext context) {
        MediaFile media = new MediaFile();
        media.setId(mediaId);
        media.setUserId(1L);
        media.setFilename("demo-" + mediaId + ".mp4");
        media.setStatus("COMPLETED");
        media.setFilePath("local://v" + mediaId);
        media.setContentHash(CANONICAL_HASH);
        store.saveMedia(media);
        checkpointService(store).saveContext(mediaId, context);
    }

    private AgentCheckpointService checkpointService(FileBackedStore store) {
        return new AgentCheckpointService(null, store.mapper(),
                new AgentCheckpointRepository(null, store.mapper(), store.checkpointMapper()));
    }

    private WorkerRun runWorker(Path storeDir, String modelUrl, AnalysisTaskMsg msg,
                                String haltMode, ObjectMapper mapper) throws Exception {
        Path msgFile = storeDir.resolve("msg-" + UUID.randomUUID() + ".json");
        mapper.writeValue(msgFile.toFile(), msg);
        Path pidFile = storeDir.resolve("pid-" + UUID.randomUUID() + ".txt");
        Process process = startWorkerProcess(storeDir, modelUrl, msgFile, haltMode, pidFile);
        String stdout = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        String stderr = new String(process.getErrorStream().readAllBytes(), StandardCharsets.UTF_8);
        assertTrue(process.waitFor(30, TimeUnit.SECONDS), "Worker JVM timed out: " + stderr);
        long pid = Files.exists(pidFile) ? Long.parseLong(Files.readString(pidFile).trim()) : process.pid();
        return new WorkerRun(pid, process.exitValue(), stdout, stderr);
    }

    private Process startWorkerProcess(Path storeDir, String modelUrl, Path msgFile,
                                       String haltMode, Path pidFile) throws IOException {
        String javaBin = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String classpath = System.getProperty("java.class.path");
        ProcessBuilder pb = new ProcessBuilder(
                javaBin, "-cp", classpath,
                IsolatedConsumerWorkerMain.class.getName(),
                "--store", storeDir.toAbsolutePath().toString(),
                "--model-url", modelUrl,
                "--msg-file", msgFile.toAbsolutePath().toString(),
                "--halt-mode", haltMode,
                "--pid-file", pidFile.toAbsolutePath().toString());
        return pb.start();
    }

    private void writeArtifact(String caseName,
                               FileBackedStore store,
                               ScriptedModelServer server,
                               List<WorkerRun> runs,
                               String killPoint,
                               Long mediaId,
                               String goal,
                               AnalysisMode mode,
                               Map<String, Object> trace,
                               AnalysisRunRecord head,
                               Map<String, Object> assertions) throws IOException {
        Files.createDirectories(ARTIFACT_DIR);
        Map<String, Object> report = new LinkedHashMap<>();
        report.put("case", caseName);
        report.put("tier", "ISOLATED_RESTART_FILE_BACKED_TWO_JVM");
        report.put("externalModelRequests", 0);
        report.put("mediaId", mediaId);
        report.put("goalDigest", AnalysisTaskKeys.goalDigest(goal, mode));
        report.put("mode", mode.name());
        report.put("messageId", head == null ? null : head.messageId());
        report.put("revisionId", head == null ? null : head.revisionId());
        report.put("killPoint", killPoint);
        report.put("pids", runs.stream().map(WorkerRun::pid).toList());
        report.put("exitCodes", runs.stream().map(WorkerRun::exitCode).toList());
        report.put("terminalPhase", head == null ? null : head.phase().name());
        report.put("terminalStage", head == null ? null : head.stage().name());
        report.put("modelJournal", server.journal());
        report.put("orderedEvents", store.readEvents());
        report.put("traceSummary", trace);
        report.put("assertions", assertions);
        store.mapper().writerWithDefaultPrettyPrinter()
                .writeValue(ARTIFACT_DIR.resolve(caseName + ".json").toFile(), report);
    }

    private record WorkerRun(long pid, int exitCode, String stdout, String stderr) { }

    private enum Scenario { PASS, FAIL_REWRITE_PASS, HOLD_FIRST_CRITIC }

    /** 父进程托管的回环 OpenAI 兼容脚本化模型服务，精确记录每条角色请求并支持在途阻断测试。 */
    private static final class ScriptedModelServer implements AutoCloseable {
        private final HttpServer server;
        private final ObjectMapper mapper = new ObjectMapper();
        private final Scenario scenario;
        private final List<Map<String, Object>> journal = new CopyOnWriteArrayList<>();
        private final AtomicInteger criticCalls = new AtomicInteger();
        private final AtomicInteger executorCalls = new AtomicInteger();
        private final CountDownLatch firstCriticArrived = new CountDownLatch(1);
        private final CountDownLatch releaseFirstCritic = new CountDownLatch(1);

        ScriptedModelServer(Scenario scenario) throws IOException {
            this.scenario = scenario;
            this.server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            this.server.setExecutor(Executors.newCachedThreadPool());
            this.server.createContext("/v1/chat/completions", this::handleChat);
            this.server.start();
        }

        String baseUrl() {
            return "http://127.0.0.1:" + server.getAddress().getPort() + "/v1";
        }

        List<Map<String, Object>> journal() {
            return new ArrayList<>(journal);
        }

        int roleCount(String role) {
            return (int) journal.stream().filter(j -> role.equals(j.get("role"))).count();
        }

        boolean awaitFirstCriticStarted(long timeout, TimeUnit unit) throws InterruptedException {
            return firstCriticArrived.await(timeout, unit);
        }

        void releaseHeldCritic() {
            releaseFirstCritic.countDown();
        }

        private void handleChat(HttpExchange exchange) throws IOException {
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            JsonNode req = mapper.readTree(body);
            String userText = "";
            for (JsonNode msg : req.path("messages")) {
                if ("user".equals(msg.path("role").asText())) userText = msg.path("content").asText();
            }
            String role = detectRole(userText);
            int seq = journal.size() + 1;
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("seq", seq);
            entry.put("timestamp", Instant.now().toString());
            entry.put("role", role);
            journal.add(entry);

            String content;
            if ("PLANNER".equals(role)) {
                content = """
                        {"understoodGoal":"核对路演场地","tasks":["核对路演场地与时间"]}
                        """;
            } else if ("EXECUTOR".equals(role)) {
                int n = executorCalls.incrementAndGet();
                String claim = n == 1 ? "周六上午十点在一号厅路演" : "周六上午十点在一号厅路演（已按反馈补充时间说明）";
                content = """
                        {
                          "title": "路演场地核对报告",
                          "conclusions": ["%s"],
                          "evidence": [
                            {"timestampMs": 0, "source": "ASR", "content": "周六上午十点在一号厅路演", "claim": "%s"}
                          ],
                          "suggestions": ["核对后续通知"]
                        }
                        """.formatted(claim, claim);
            } else {
                int c = criticCalls.incrementAndGet();
                if (scenario == Scenario.HOLD_FIRST_CRITIC && c == 1) {
                    firstCriticArrived.countDown();
                    try {
                        releaseFirstCritic.await(15, TimeUnit.SECONDS);
                    } catch (InterruptedException ignored) {
                        Thread.currentThread().interrupt();
                    }
                }
                if (scenario == Scenario.FAIL_REWRITE_PASS && c == 1) {
                    content = """
                            {"passed":false,"issueType":"REWRITE","feedback":["在结论中明确补充时间说明"],"missingRequirements":[],"unsupportedClaims":[],"requiredTimestamps":[]}
                            """;
                } else {
                    content = """
                            {"passed":true,"issueType":"NONE","feedback":[],"missingRequirements":[],"unsupportedClaims":[],"requiredTimestamps":[]}
                            """;
                }
            }

            Map<String, Object> resp = Map.of(
                    "id", "chatcmpl-" + seq,
                    "object", "chat.completion",
                    "created", Instant.now().getEpochSecond(),
                    "model", "scripted-local-model",
                    "choices", List.of(Map.of(
                            "index", 0,
                            "message", Map.of("role", "assistant", "content", content),
                            "finish_reason", "stop")),
                    "usage", Map.of("prompt_tokens", 120, "completion_tokens", 60, "total_tokens", 180));
            byte[] bytes = mapper.writeValueAsBytes(resp);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        }

        private String detectRole(String prompt) {
            if (prompt.contains("Video Agent 的 Planner")) return "PLANNER";
            if (prompt.contains("Video Agent 的 Critic")) return "CRITIC";
            return "EXECUTOR";
        }

        @Override
        public void close() {
            releaseFirstCritic.countDown();
            server.stop(0);
        }
    }
}
