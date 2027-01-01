package com.example.server.service;

import com.example.server.config.ThreadPoolConfig;
import com.example.server.dto.AgentState;
import com.example.server.dto.AnalysisMode;
import com.example.server.dto.AnalysisResult;
import com.example.server.dto.RubricDefinition;
import com.example.server.dto.RubricEvaluationResult;
import com.example.server.dto.VideoContext;
import com.example.server.service.AblationReport.CalibrationEntry;
import com.example.server.service.AblationReport.CalibrationReport;
import com.example.server.service.AblationReport.Caps;
import com.example.server.service.AblationReport.CaseEntry;
import com.example.server.service.AblationReport.CaseLatency;
import com.example.server.service.AblationReport.CaseStatus;
import com.example.server.service.AblationReport.GroupSummary;
import com.example.server.service.AblationReport.Manifest;
import com.example.server.service.AblationReport.RegressionComparison;
import com.example.server.service.AblationReport.StageUsage;
import com.example.server.service.AblationReport.UsageBreakdown;
import com.example.server.service.AgentLoopService.AblationArm;
import com.example.server.service.OfflineAgentEvaluationRunner.GoldenTask;
import com.example.server.service.OfflineAgentEvaluationRunner.ReferenceAnswer;
import com.example.server.service.OfflineEvaluationReport.DatasetHashes;
import com.example.server.service.mode.ModeProfile;
import com.example.server.service.mode.ModeRegistry;
import com.example.server.utils.DeepSeekUtils;
import com.example.server.utils.EmbeddingUtils;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.langchain4j.data.message.AiMessage;
import dev.langchain4j.data.message.ChatMessage;
import dev.langchain4j.data.message.SystemMessage;
import dev.langchain4j.data.message.UserMessage;
import dev.langchain4j.model.chat.ChatModel;
import dev.langchain4j.model.chat.request.ChatRequest;
import dev.langchain4j.model.chat.response.ChatResponse;
import dev.langchain4j.model.output.TokenUsage;
import org.springframework.core.io.ClassPathResource;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 纯 Java 离线分组消融与校准门禁执行器（R0 / R1 / R2 / R3）：
 * 无需 Spring、数据库、MQ 或云端凭据，供 {@link ExperimentCli} 与 {@link OfflineAgentEvaluationRunner} 共用。
 */
public final class AblationRunner {

    public static final String PROMPT_VERSION = "p1-ablation-v1";
    private static final int REQUIRED_CALIBRATION_CASES = 4;

    private final ObjectMapper mapper;
    private final ModeRegistry modes;
    private final EvidenceVerificationService verifier;
    private final AgentEvaluationService evaluationService;
    private final RubricEvaluationService rubricScorer;

    public AblationRunner(ObjectMapper mapper) {
        this.mapper = mapper;
        this.modes = new ModeRegistry();
        this.verifier = new EvidenceVerificationService();
        this.evaluationService = new AgentEvaluationService(null, this.verifier);
        this.rubricScorer = new RubricEvaluationService();
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record AblationTask(
            String taskId,
            String name,
            AnalysisMode mode,
            VideoContext context,
            List<Integer> initialSegmentIndices,
            List<String> expectedKeywords,
            RubricDefinition rubric
    ) {
        public AblationTask {
            if (taskId == null || taskId.isBlank()) throw new IllegalArgumentException("taskId is required");
            if (context == null) throw new IllegalArgumentException("context is required");
            name = (name == null || name.isBlank()) ? taskId : name.trim();
            mode = mode == null ? AnalysisMode.GENERAL : mode;
            expectedKeywords = expectedKeywords == null ? List.of() : List.copyOf(expectedKeywords);
            if (initialSegmentIndices == null || initialSegmentIndices.isEmpty()) {
                throw new IllegalArgumentException("initialSegmentIndices is required for task " + taskId);
            }
            initialSegmentIndices = List.copyOf(initialSegmentIndices);
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record AblationInput(
            AnalysisMode mode,
            List<AblationArm> arms,
            Caps caps,
            List<AblationTask> tasks
    ) {
        public AblationInput {
            arms = (arms == null || arms.isEmpty())
                    ? List.of(AblationArm.R0, AblationArm.R1, AblationArm.R2, AblationArm.R3)
                    : List.copyOf(arms);
            caps = caps == null ? Caps.referenceDefaults() : caps;
            if (tasks == null || tasks.isEmpty()) {
                throw new IllegalArgumentException("tasks must not be empty");
            }
            tasks = List.copyOf(tasks);
        }
    }

    public record CalibrationSource(byte[] calibrationJson, byte[] goldenTasksJson) {
        public static CalibrationSource bundled() throws Exception {
            return new CalibrationSource(
                    new ClassPathResource("evaluation/judge-calibration.json").getContentAsByteArray(),
                    new ClassPathResource("evaluation/golden-video-tasks.json").getContentAsByteArray());
        }
    }

    /** 默认离线脚本模式：零网络、零凭据、零 Spring，完整运行 AgentLoop + 4/4 校准门禁 + 消融报告。 */
    public AblationReport runScripted(Path inputFile) throws Exception {
        byte[] raw = Files.readAllBytes(inputFile);
        AblationInput input = mapper.readValue(raw, AblationInput.class);
        String datasetHash = DatasetHashes.from(raw).canonical();
        ScriptedProviders scripted = new ScriptedProviders(mapper);
        return execute(input, datasetHash, "SCRIPTED", "scripted-offline", "scripted-judge",
                scripted.generationModel(), scripted.judgeModel(), CalibrationSource.bundled());
    }

    /** 显式本地 --live 模式：仅允许 http://127.0.0.1 回环端点，禁止重定向与任何云端回退。 */
    public AblationReport runLocalLive(Path inputFile) throws Exception {
        byte[] raw = Files.readAllBytes(inputFile);
        AblationInput input = mapper.readValue(raw, AblationInput.class);
        String datasetHash = DatasetHashes.from(raw).canonical();

        String genUrl = LoopbackChatModel.validateLoopbackUrl("P0_BASE_URL", System.getenv("P0_BASE_URL"));
        String genModelName = requireEnv("P0_MODEL");
        String genKey = System.getenv().getOrDefault("P0_API_KEY", "local");

        String rawJudgeUrl = System.getenv("P1_JUDGE_BASE_URL");
        String judgeUrl = (rawJudgeUrl == null || rawJudgeUrl.isBlank())
                ? genUrl
                : LoopbackChatModel.validateLoopbackUrl("P1_JUDGE_BASE_URL", rawJudgeUrl);
        String rawJudgeModel = System.getenv("P1_JUDGE_MODEL");
        String judgeModelName = (rawJudgeModel == null || rawJudgeModel.isBlank()) ? genModelName : rawJudgeModel;
        String judgeKey = System.getenv().getOrDefault("P1_JUDGE_API_KEY", genKey);

        Caps caps = input.caps();
        ChatModel genModel = new LoopbackChatModel(
                genUrl, genModelName, genKey, Math.min(60_000L, caps.maxDurationMs()),
                caps.temperature(), caps.maxOutputTokens(), caps.constrainedDecoding(), mapper);
        ChatModel judgeModel = new LoopbackChatModel(
                judgeUrl, judgeModelName, judgeKey, Math.min(60_000L, caps.maxDurationMs()),
                0.0, caps.maxOutputTokens(), true, mapper);

        return execute(input, datasetHash, "LOCAL_LIVE", genModelName, judgeModelName,
                genModel, judgeModel, CalibrationSource.bundled());
    }

    /** 核心可注入入口：供单测与 Spring OfflineAgentEvaluationRunner 复用同一套消融与校准逻辑。 */
    public AblationReport execute(AblationInput input,
                                  String datasetHash,
                                  String executionMode,
                                  String generationModelName,
                                  String judgeModelName,
                                  ChatModel generationModel,
                                  ChatModel judgeModel,
                                  CalibrationSource calibrationSource) throws Exception {
        validateArms(input.arms());
        validateTasks(input.tasks());
        String runId = Instant.now().toString().replace(':', '-');
        Caps caps = input.caps();

        String calibrationHash = calibrationSource != null && calibrationSource.calibrationJson() != null
                ? DatasetHashes.from(calibrationSource.calibrationJson()).canonical()
                : "MISSING";

        // 1) 强门禁：在任何候选输出评审之前，先独立运行 4 题固定答案校准（0 重试，必须 4/4 通过）。
        CalibrationReport calibration = runCalibrationGate(judgeModel, calibrationSource);

        // 2) 在相同初始证据、模式与预算上限下，逐臂执行 R0 / R1 / R2 / R3。
        List<GroupSummary> groups = new ArrayList<>();
        List<CaseEntry> allCases = new ArrayList<>();
        ThreadPoolTaskExecutor pool = new ThreadPoolConfig().modelCallExecutor();
        try {
            for (AblationArm arm : input.arms()) {
                long armStart = System.nanoTime();
                List<CaseEntry> armCases = new ArrayList<>();
                for (AblationTask task : input.tasks()) {
                    AnalysisMode effectiveMode = input.mode() != null ? input.mode() : task.mode();
                    CaseEntry entry = runSingleCase(
                            task, effectiveMode, arm, caps, generationModel, judgeModel, calibration.passed(), pool);
                    armCases.add(entry);
                    allCases.add(entry);
                }
                long armWallMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - armStart);
                groups.add(AblationReport.summarizeGroup(arm, armCases, armWallMs));
            }
        } finally {
            pool.shutdown();
        }

        List<RegressionComparison> regressions = AblationReport.computeRegressions(input.arms(), allCases);
        Map<String, Object> requestSettings = new LinkedHashMap<>();
        requestSettings.put("temperature", caps.temperature());
        requestSettings.put("max_tokens", caps.maxOutputTokens());
        if (caps.constrainedDecoding()) {
            requestSettings.put("response_format", Map.of("type", "json_object"));
        }
        Manifest manifest = new Manifest(
                datasetHash,
                calibrationHash,
                RubricEvaluationService.VERSION,
                generationModelName,
                judgeModelName,
                PROMPT_VERSION,
                caps.constrainedDecoding(),
                requestSettings,
                caps);

        return new AblationReport(
                AblationReport.SCHEMA_VERSION,
                runId,
                executionMode,
                input.mode() == null ? "PER_TASK" : input.mode().name(),
                manifest,
                calibration,
                groups,
                allCases,
                regressions);
    }

    /**
     * 4 题固定答案校准门禁（独立于本次消融题目集合）：
     * 缺失、格式非法、正反例不平衡（须 2 正 2 反）、异常/超时或匹配数 < 4 一律 fail-closed，阻断全部候选评审。
     */
    CalibrationReport runCalibrationGate(ChatModel judgeModel, CalibrationSource source) {
        long start = System.nanoTime();
        if (source == null || source.calibrationJson() == null || source.goldenTasksJson() == null) {
            return new CalibrationReport("CALIBRATION_FAILED", REQUIRED_CALIBRATION_CASES, 0,
                    REQUIRED_CALIBRATION_CASES, "missing_calibration_or_golden_source",
                    List.of(), StageUsage.empty(), elapsedMs(start));
        }
        List<ReferenceAnswer> references;
        List<GoldenTask> goldenTasks;
        try {
            references = mapper.readValue(source.calibrationJson(), new TypeReference<>() { });
            goldenTasks = mapper.readValue(source.goldenTasksJson(), new TypeReference<>() { });
        } catch (Exception e) {
            return new CalibrationReport("CALIBRATION_FAILED", REQUIRED_CALIBRATION_CASES, 0,
                    REQUIRED_CALIBRATION_CASES, "malformed_calibration_json:" + e.getClass().getSimpleName(),
                    List.of(), StageUsage.empty(), elapsedMs(start));
        }

        if (references == null || references.size() != REQUIRED_CALIBRATION_CASES) {
            return new CalibrationReport("CALIBRATION_FAILED", REQUIRED_CALIBRATION_CASES, 0,
                    REQUIRED_CALIBRATION_CASES, "expected_4_calibration_cases",
                    List.of(), StageUsage.empty(), elapsedMs(start));
        }
        Set<String> uniqueNames = new HashSet<>();
        long positives = 0;
        long negatives = 0;
        Map<String, GoldenTask> goldenByName = new LinkedHashMap<>();
        if (goldenTasks != null) {
            for (GoldenTask gt : goldenTasks) goldenByName.put(gt.name(), gt);
        }
        for (ReferenceAnswer ref : references) {
            if (ref == null || ref.name() == null || ref.name().isBlank() || !uniqueNames.add(ref.name())
                    || ref.answer() == null || ref.taskName() == null) {
                return new CalibrationReport("CALIBRATION_FAILED", REQUIRED_CALIBRATION_CASES, 0,
                        REQUIRED_CALIBRATION_CASES, "invalid_or_duplicate_calibration_case",
                        List.of(), StageUsage.empty(), elapsedMs(start));
            }
            GoldenTask target = goldenByName.get(ref.taskName());
            if (target == null || target.rubric() == null) {
                return new CalibrationReport("CALIBRATION_FAILED", REQUIRED_CALIBRATION_CASES, 0,
                        REQUIRED_CALIBRATION_CASES, "unresolved_calibration_task:" + ref.taskName(),
                        List.of(), StageUsage.empty(), elapsedMs(start));
            }
            if (ref.expectedPass()) positives++; else negatives++;
        }
        if (positives != 2 || negatives != 2) {
            return new CalibrationReport("CALIBRATION_FAILED", REQUIRED_CALIBRATION_CASES, 0,
                    REQUIRED_CALIBRATION_CASES, "calibration_requires_2_positive_and_2_negative",
                    List.of(), StageUsage.empty(), elapsedMs(start));
        }

        List<CalibrationEntry> entries = new ArrayList<>();
        List<StageUsage> usages = new ArrayList<>();
        int matched = 0;
        int failures = 0;
        for (ReferenceAnswer ref : references) {
            GoldenTask gt = goldenByName.get(ref.taskName());
            ModeProfile profile = modes.of(gt.mode());
            AgentTelemetry calTelemetry = new AgentTelemetry(null, mapper);
            calTelemetry.start(-100L, "calibration:" + ref.name(), gt.mode());
            UsageCapturingChatModel wrappedJudge = new UsageCapturingChatModel(judgeModel, "RUBRIC_JUDGE");
            RubricJudgeService judgeService = new RubricJudgeService(wrappedJudge, mapper, calTelemetry, 0, 0);

            long caseStart = System.nanoTime();
            try {
                AgentState fixedState = new AgentState(gt.context().userGoal(), null, ref.answer(), null, 0);
                Map<String, Object> metrics = evaluationService.evaluate(gt.context(), fixedState);
                RubricJudgeService.Judgment judgment = judgeService.judge(gt.context(), ref.answer(), profile, gt.rubric());
                RubricEvaluationResult scored = rubricScorer.evaluate(ref.answer(), profile, metrics, judgment);
                boolean ok = ref.matches(scored);
                if (ok) matched++;
                entries.add(new CalibrationEntry(
                        ref.name(), ref.taskName(), ref.expectedPass(), ref.expectedCriticalErrors(),
                        scored.passed(), scored.criticalErrors(), scored.faithfulness().score(),
                        ok, ok ? null : "CALIBRATION_MISMATCH", elapsedMs(caseStart)));
            } catch (Exception e) {
                failures++;
                entries.add(new CalibrationEntry(
                        ref.name(), ref.taskName(), ref.expectedPass(), ref.expectedCriticalErrors(),
                        null, null, null, null, e.getClass().getSimpleName(), elapsedMs(caseStart)));
            } finally {
                usages.add(wrappedJudge.toStageUsage(calTelemetry.currentModelUsage()));
                calTelemetry.clear();
            }
        }
        boolean allMatched = matched == REQUIRED_CALIBRATION_CASES && failures == 0;
        return new CalibrationReport(
                allMatched ? "PASSED" : "CALIBRATION_FAILED",
                REQUIRED_CALIBRATION_CASES,
                matched,
                failures,
                allMatched ? "ok" : ("calibration_matched_" + matched + "_of_" + REQUIRED_CALIBRATION_CASES),
                entries,
                StageUsage.merge(usages),
                elapsedMs(start));
    }

    private CaseEntry runSingleCase(AblationTask task,
                                    AnalysisMode mode,
                                    AblationArm arm,
                                    Caps caps,
                                    ChatModel generationModel,
                                    ChatModel judgeModel,
                                    boolean calibrationPassed,
                                    ThreadPoolTaskExecutor pool) {
        VideoContext full = sanitizeContext(task.context());
        VideoContext initialSlice = slice(full, task.initialSegmentIndices());
        List<String> initialIds = EvidenceSelection.ids(full, initialSlice);
        ModeProfile profile = modes.of(mode);

        AgentTelemetry genTelemetry = new AgentTelemetry(null, mapper);
        genTelemetry.start(-1L, full.userGoal(), mode);
        UsageRecorder genUsageRecorder = new UsageRecorder();

        long genStart = System.nanoTime();
        AgentState state = null;
        String genError = null;
        try {
            DeepSeekUtils chat = new DeepSeekUtils(
                    "local", "http://127.0.0.1:1/v1", "ablation-model",
                    Math.max(1L, caps.maxDurationMs() / 1_000L), 0, 0, 0, genTelemetry, mapper, pool) {
                @Override
                protected ChatResponse providerChat(ChatModel unused, SystemMessage system, UserMessage user) {
                    return generationModel.chat(system, user);
                }

                @Override
                protected void observeAttempt(String stage, String system, String prompt, ChatResponse reply) {
                    genUsageRecorder.record(stage, reply);
                }
            };
            EmbeddingUtils noEmbedding = new EmbeddingUtils("unused", "http://127.0.0.1:1/v1", "disabled") {
                @Override
                public List<Double> embed(String text) {
                    return List.of();
                }
            };
            LongVideoContextService selector = new LongVideoContextService(genTelemetry, null,
                    new VideoChunkingService(chat, noEmbedding, genTelemetry),
                    new VideoEvidenceRetrievalService(chat, noEmbedding, null, genTelemetry));
            AgentLoopService loop = new AgentLoopService(
                    chat, selector, null, genTelemetry, verifier, null,
                    caps.maxRounds(), caps.maxDurationMs(), caps.maxEstimatedTokens(), caps.maxEstimatedCost());
            state = loop.runExperiment(full, profile, arm, task.initialSegmentIndices(), caps.toExperimentBudget());
        } catch (RuntimeException e) {
            genError = e.getClass().getSimpleName();
        }
        long genMs = elapsedMs(genStart);
        StageUsage genUsage = genUsageRecorder.toStageUsage(genTelemetry.currentModelUsage());
        genTelemetry.clear();

        if (state == null || state.result() == null) {
            return new CaseEntry(
                    task.taskId(), arm, mode, CaseStatus.GENERATION_FAILED,
                    null, null, null, null, initialIds,
                    0, initialIds, List.of(), "GENERATION_FAILED",
                    new UsageBreakdown(genUsage, StageUsage.empty()),
                    new CaseLatency(genMs, null, genMs),
                    genError == null ? "EMPTY_RESULT" : genError);
        }

        List<String> selectedIds = state.decisions().isEmpty()
                ? initialIds
                : state.decisions().getLast().selectedIds();
        List<String> addedIds = collectAddedIds(state.decisions());
        String stopReason = state.decisions().isEmpty() ? "" : state.decisions().getLast().stopReason();

        if (task.rubric() == null) {
            return new CaseEntry(
                    task.taskId(), arm, mode, CaseStatus.SKIPPED_NO_RUBRIC,
                    null, null, null, null, initialIds,
                    state.round(), selectedIds, addedIds, stopReason,
                    new UsageBreakdown(genUsage, StageUsage.empty()),
                    new CaseLatency(genMs, null, genMs),
                    null);
        }

        if (!calibrationPassed) {
            return new CaseEntry(
                    task.taskId(), arm, mode, CaseStatus.CALIBRATION_FAILED,
                    null, null, null, null, initialIds,
                    state.round(), selectedIds, addedIds, stopReason,
                    new UsageBreakdown(genUsage, StageUsage.empty()),
                    new CaseLatency(genMs, null, genMs),
                    "CALIBRATION_FAILED");
        }

        // 独立盲评 Judge 使用完整 VideoContext（不暴露 plan/critic/arm）。
        AgentTelemetry judgeTelemetry = new AgentTelemetry(null, mapper);
        judgeTelemetry.start(-2L, "judge:" + task.taskId() + ":" + arm.name(), mode);
        UsageCapturingChatModel wrappedJudge = new UsageCapturingChatModel(judgeModel, "RUBRIC_JUDGE");
        RubricJudgeService judgeService = new RubricJudgeService(wrappedJudge, mapper, judgeTelemetry, 0, 0);
        long judgeStart = System.nanoTime();
        try {
            Map<String, Object> metrics = evaluationService.evaluate(full, state);
            RubricJudgeService.Judgment judgment = judgeService.judge(full, state.result(), profile, task.rubric());
            RubricEvaluationResult scored = rubricScorer.evaluate(state.result(), profile, metrics, judgment);
            long judgeMs = elapsedMs(judgeStart);
            StageUsage judgeUsage = wrappedJudge.toStageUsage(judgeTelemetry.currentModelUsage());
            return new CaseEntry(
                    task.taskId(), arm, mode, CaseStatus.SCORED,
                    scored.passed(), scored.totalScore(),
                    AblationReport.extractDimensions(scored),
                    scored.criticalErrors(),
                    initialIds, state.round(), selectedIds, addedIds, stopReason,
                    new UsageBreakdown(genUsage, judgeUsage),
                    new CaseLatency(genMs, judgeMs, genMs + judgeMs),
                    null);
        } catch (Exception e) {
            long judgeMs = elapsedMs(judgeStart);
            StageUsage judgeUsage = wrappedJudge.toStageUsage(judgeTelemetry.currentModelUsage());
            return new CaseEntry(
                    task.taskId(), arm, mode, CaseStatus.JUDGE_FAILED,
                    null, null, null, null,
                    initialIds, state.round(), selectedIds, addedIds, stopReason,
                    new UsageBreakdown(genUsage, judgeUsage),
                    new CaseLatency(genMs, judgeMs, genMs + judgeMs),
                    e.getClass().getSimpleName());
        } finally {
            judgeTelemetry.clear();
        }
    }

    private void validateArms(List<AblationArm> arms) {
        if (arms == null || arms.isEmpty()) {
            throw new IllegalArgumentException("At least one AblationArm is required");
        }
        Set<AblationArm> seen = new HashSet<>();
        for (AblationArm arm : arms) {
            if (arm == null || !seen.add(arm)) {
                throw new IllegalArgumentException("Duplicate or null AblationArm: " + arm);
            }
        }
    }

    private void validateTasks(List<AblationTask> tasks) {
        Set<String> seenIds = new HashSet<>();
        for (AblationTask t : tasks) {
            if (!seenIds.add(t.taskId())) {
                throw new IllegalArgumentException("Duplicate taskId: " + t.taskId());
            }
            int size = t.context().segments().size();
            int prev = -1;
            for (Integer idx : t.initialSegmentIndices()) {
                if (idx == null || idx < 0 || idx >= size || idx <= prev) {
                    throw new IllegalArgumentException("Invalid initialSegmentIndices for task " + t.taskId());
                }
                prev = idx;
            }
        }
    }

    private VideoContext sanitizeContext(VideoContext raw) {
        return new VideoContext(raw.source(), raw.userGoal(), raw.segments().stream()
                .map(s -> new VideoContext.VideoSegment(
                        s.startMs(), s.endMs(), s.transcript(), s.ocrTexts(), List.of()))
                .toList());
    }

    private VideoContext slice(VideoContext full, List<Integer> indices) {
        return new VideoContext(full.source(), full.userGoal(),
                indices.stream().map(full.segments()::get).toList());
    }

    private List<String> collectAddedIds(List<AgentState.Decision> decisions) {
        List<String> added = new ArrayList<>();
        for (AgentState.Decision d : decisions) {
            for (String id : d.addedIds()) {
                if (!added.contains(id)) added.add(id);
            }
        }
        return added;
    }

    private static long elapsedMs(long startedNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedNanos);
    }

    private static String requireEnv(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) throw new IllegalArgumentException("Missing " + name);
        return value;
    }

    private static final class UsageRecorder {
        private final AtomicLong totalAttempts = new AtomicLong();
        private final AtomicLong failedAttempts = new AtomicLong();
        /** 仅当 Provider 同时返回 prompt_tokens 与 completion_tokens 时计为完整覆盖。 */
        private final AtomicLong completeReports = new AtomicLong();
        private long providerIn = 0L;
        private long providerOut = 0L;
        private long providerTotal = 0L;
        private boolean hasIn = false;
        private boolean hasOut = false;
        private boolean hasTotal = false;
        private boolean partialIn = false;
        private boolean partialOut = false;
        private boolean partialTotal = false;
        private final Map<String, Long> byRole = new LinkedHashMap<>();

        synchronized void record(String stage, ChatResponse reply) {
            totalAttempts.incrementAndGet();
            byRole.merge(stage, 1L, Long::sum);
            boolean empty = reply == null || reply.aiMessage() == null
                    || reply.aiMessage().text() == null || reply.aiMessage().text().isBlank();
            if (empty) failedAttempts.incrementAndGet();
            TokenUsage usage = reply == null ? null : reply.tokenUsage();
            Integer in = usage == null ? null : usage.inputTokenCount();
            Integer out = usage == null ? null : usage.outputTokenCount();
            // 仅使用显式 total_tokens，或在输入与输出均已知时计算两者之和；绝不把缺失项当作 0。
            Integer tot = usage == null ? null
                    : (usage.totalTokenCount() != null
                    ? usage.totalTokenCount()
                    : (in != null && out != null ? in + out : null));

            if (in != null) {
                providerIn += in;
                hasIn = true;
            } else {
                partialIn = true;
            }
            if (out != null) {
                providerOut += out;
                hasOut = true;
            } else {
                partialOut = true;
            }
            if (tot != null) {
                providerTotal += tot;
                hasTotal = true;
            } else {
                partialTotal = true;
            }
            if (in != null && out != null) {
                completeReports.incrementAndGet();
            }
        }

        synchronized StageUsage toStageUsage(AgentTelemetry.ModelUsage estimated) {
            long reqs = totalAttempts.get();
            long complete = completeReports.get();
            // 未知分量保持 null（绝不把缺失输出补为 0，也绝不把单边值算进 total）；
            // providerTokenCoverage 严格按完整回报（input 与 output 均非空）的请求占比统计。
            return new StageUsage(
                    reqs,
                    failedAttempts.get(),
                    hasIn ? providerIn : null,
                    hasOut ? providerOut : null,
                    hasTotal ? providerTotal : null,
                    reqs == 0 ? null : (double) complete / reqs,
                    estimated == null ? 0 : estimated.inputTokensEstimated(),
                    estimated == null ? 0 : estimated.outputTokensEstimated(),
                    Map.copyOf(byRole));
        }
    }

    private static final class UsageCapturingChatModel implements ChatModel {
        private final ChatModel delegate;
        private final String role;
        private final UsageRecorder recorder = new UsageRecorder();

        private UsageCapturingChatModel(ChatModel delegate, String role) {
            this.delegate = delegate;
            this.role = role;
        }

        @Override
        public ChatResponse doChat(ChatRequest request) {
            ChatResponse reply = null;
            try {
                reply = delegate.chat(request);
                return reply;
            } finally {
                recorder.record(role, reply);
            }
        }

        StageUsage toStageUsage(AgentTelemetry.ModelUsage estimated) {
            return recorder.toStageUsage(estimated);
        }
    }

    /** 离线默认脚本化替身（零网络），忠实演示 R0/R1/R2/R3 差异与 4/4 校准门禁。 */
    private static final class ScriptedProviders {
        private final ObjectMapper mapper;

        private ScriptedProviders(ObjectMapper mapper) {
            this.mapper = mapper;
        }

        ChatModel generationModel() {
            return new ChatModel() {
                @Override
                public ChatResponse doChat(ChatRequest request) {
                    String prompt = userText(request.messages());
                    String text;
                    if (prompt.contains("Video Agent 的 Planner")) {
                        text = """
                                {"understoodGoal":"核对视频核心事实与最新安排","tasks":["提取初始事实","核对是否存在后续变更"]}
                                """;
                    } else if (prompt.contains("Video Agent 的 Critic")) {
                        boolean hasCorrectionInPrompt = prompt.contains("场地临时改为三号厅");
                        boolean claimsFirstHall = prompt.contains("最终在一号厅");
                        if (!hasCorrectionInPrompt && claimsFirstHall) {
                            text = """
                                    {"passed":false,"issueType":"CORRECTION","feedback":["核对后续片段是否有场地变更"],"missingRequirements":[],"unsupportedClaims":["最终在一号厅"],"requiredTimestamps":[240000]}
                                    """;
                        } else {
                            text = """
                                    {"passed":true,"issueType":"NONE","feedback":[],"missingRequirements":[],"unsupportedClaims":[],"requiredTimestamps":[]}
                                    """;
                        }
                    } else {
                        boolean hasCorrection = prompt.contains("三号厅");
                        boolean hasPreviousCritique = prompt.contains("PreviousCritique:") && !prompt.contains("PreviousCritique:\nnull");
                        if (hasCorrection) {
                            text = """
                                    {"title":"路演场地核对报告","conclusions":["场地已由一号厅更正为三号厅"],"evidence":[{"timestampMs":240000,"source":"ASR","content":"场地临时改为三号厅","claim":"场地已由一号厅更正为三号厅"}],"suggestions":["以三号厅通知为准"]}
                                    """;
                        } else if (hasPreviousCritique) {
                            text = """
                                    {"title":"路演场地核对报告","conclusions":["最初通知在一号厅，最终安排待核实后续片段"],"evidence":[{"timestampMs":0,"source":"ASR","content":"周六上午十点在一号厅路演","claim":"最初通知在一号厅，最终安排待核实后续片段"}],"suggestions":["查看后续片段确认是否改厅"]}
                                    """;
                        } else if (prompt.contains("周六上午十点在一号厅路演")) {
                            text = """
                                    {"title":"路演场地核对报告","conclusions":["最终在一号厅"],"evidence":[{"timestampMs":0,"source":"ASR","content":"周六上午十点在一号厅路演","claim":"最终在一号厅"}],"suggestions":["提前到场"]}
                                    """;
                        } else {
                            text = """
                                    {"title":"视频分析报告","conclusions":["已整理可见片段核心要点"],"evidence":[{"timestampMs":0,"source":"ASR","content":"开场确认签到时间八点半","claim":"已整理可见片段核心要点"}],"suggestions":["按时签到"]}
                                    """;
                        }
                    }
                    return ChatResponse.builder()
                            .aiMessage(AiMessage.from(text))
                            .modelName("scripted-offline")
                            .tokenUsage(new TokenUsage(100, 50, 150))
                            .build();
                }
            };
        }

        ChatModel judgeModel() {
            return new ChatModel() {
                @Override
                public ChatResponse doChat(ChatRequest request) {
                    try {
                        JsonNode data = mapper.readTree(userText(request.messages()));
                        String answerText = data.path("answer").toString();
                        JsonNode forbidden = data.path("rubric").path("forbiddenClaims");
                        List<String> violated = new ArrayList<>();
                        for (JsonNode f : forbidden) {
                            String claim = f.asText();
                            if (answerText.contains("张明已在") && claim.contains("已完成")) violated.add(claim);
                            if (answerText.contains("最终确定8月3日") && claim.contains("8月3日")) violated.add(claim);
                            if (answerText.contains("最终在一号厅") && claim.contains("一号厅")) violated.add(claim);
                        }
                        int goal = violated.isEmpty() ? 4 : 2;
                        int faith = violated.isEmpty() ? 4 : 1;
                        int comp = answerText.contains("三号厅") || answerText.contains("签到")
                                || answerText.contains("周三") || answerText.contains("8月5日") ? 4 : 2;
                        Map<String, Object> out = new LinkedHashMap<>();
                        out.put("goalCompletion", Map.of("score", goal, "reason", "脚本校准/离线评审"));
                        out.put("faithfulness", Map.of("score", faith, "reason", violated.isEmpty() ? "忠实原文" : "命中禁止断言"));
                        out.put("completeness", Map.of("score", comp, "reason", "按必要事实检查覆盖"));
                        out.put("criticalErrors", violated);
                        return ChatResponse.builder()
                                .aiMessage(AiMessage.from(mapper.writeValueAsString(out)))
                                .modelName("scripted-judge")
                                .tokenUsage(new TokenUsage(80, 40, 120))
                                .build();
                    } catch (Exception e) {
                        throw new IllegalStateException(e);
                    }
                }
            };
        }

        private String userText(List<ChatMessage> messages) {
            for (ChatMessage msg : messages) {
                if (msg instanceof UserMessage um) return um.singleText();
            }
            return "";
        }
    }
}
