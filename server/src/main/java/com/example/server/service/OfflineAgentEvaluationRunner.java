package com.example.server.service;

import com.example.server.dto.AgentState;
import com.example.server.dto.AnalysisMode;
import com.example.server.dto.AnalysisResult;
import com.example.server.dto.RubricDefinition;
import com.example.server.dto.RubricEvaluationResult;
import com.example.server.dto.VideoContext;
import com.example.server.service.OfflineEvaluationReport.Calibration;
import com.example.server.service.OfflineEvaluationReport.CaseResult;
import com.example.server.service.OfflineEvaluationReport.DatasetHashes;
import com.example.server.service.OfflineEvaluationReport.Stage;
import com.example.server.service.OfflineEvaluationReport.Status;
import com.example.server.service.mode.ModeProfile;
import com.example.server.service.mode.ModeRegistry;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Component;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

@Component
@ConditionalOnProperty(name = "agent.evaluation.enabled", havingValue = "true")
public class OfflineAgentEvaluationRunner implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(OfflineAgentEvaluationRunner.class);

    private final AgentLoopService agentLoopService;
    private final AgentEvaluationService evaluationService;
    private final AgentTelemetry telemetry;
    private final ObjectMapper objectMapper;
    private final ModeRegistry modes;
    private final RubricJudgeService judge;
    private final RubricEvaluationService scorer;
    private final String generationModel;
    private final String judgeModel;
    private final Path output;
    private final String baselineFile;

    public OfflineAgentEvaluationRunner(AgentLoopService agentLoopService, AgentEvaluationService evaluationService,
                                        AgentTelemetry telemetry, ObjectMapper objectMapper, ModeRegistry modes,
                                        RubricJudgeService judge, RubricEvaluationService scorer,
                                        @Value("${ai.deepseek.model}") String generationModel,
                                        @Value("${agent.evaluation.judge.model}") String judgeModel,
                                        @Value("${agent.evaluation.output:target/evaluation}") Path output,
                                        @Value("${agent.evaluation.baseline:}") String baselineFile) {
        this.agentLoopService = agentLoopService;
        this.evaluationService = evaluationService;
        this.telemetry = telemetry;
        this.objectMapper = objectMapper;
        this.modes = modes;
        this.judge = judge;
        this.scorer = scorer;
        this.generationModel = generationModel;
        this.judgeModel = judgeModel;
        this.output = output;
        this.baselineFile = baselineFile;
    }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        long started = System.nanoTime();
        byte[] dataset = new ClassPathResource("evaluation/golden-video-tasks.json").getContentAsByteArray();
        DatasetHashes hashes = DatasetHashes.from(dataset);
        List<GoldenTask> tasks = objectMapper.readValue(dataset, new TypeReference<>() { });
        List<ReferenceAnswer> references = objectMapper.readValue(
                new ClassPathResource("evaluation/judge-calibration.json").getContentAsByteArray(),
                new TypeReference<>() { });
        OfflineEvaluationReport baseline = baselineFile.isBlank() ? null
                : objectMapper.readValue(Path.of(baselineFile).toFile(), OfflineEvaluationReport.class);
        Files.createDirectories(output);
        String runId = Instant.now().toString().replace(':', '-');
        List<CaseResult> cases = new ArrayList<>();
        List<Calibration> calibration = new ArrayList<>();
        long taskId = -1;
        for (GoldenTask task : tasks) {
            CaseResult result = generateAndScore(taskId--, task);
            cases.add(result);
            log.info("offline_agent_evaluation name={} status={} metrics={} score={}",
                    task.name(), result.status(), result.metrics(),
                    result.rubric() == null ? null : result.rubric().totalScore());
        }
        for (ReferenceAnswer reference : references) {
            GoldenTask task = tasks.stream().filter(item -> item.name().equals(reference.taskName()))
                    .findFirst().orElse(null);
            if (task == null || task.rubric() == null) continue;
            AgentState fixed = new AgentState(task.context().userGoal(), null, reference.answer(), null, 0);
            CaseResult result = score(taskId--, task, fixed, null);
            RubricEvaluationResult rubric = result.rubric();
            Boolean matched = rubric == null ? null : reference.matches(rubric);
            calibration.add(new Calibration(reference.name(), reference.expectedPass(),
                    reference.expectedCriticalErrors(), matched, result));
        }

        var summary = OfflineEvaluationReport.summarize(cases, calibration);
        var comparison = OfflineEvaluationReport.compare(baseline, hashes, judgeModel, summary);
        if (baseline != null && comparison == null) {
            log.warn("跳过版本对比，请确认两次评测均完整，且样例、量表版本与评审模型一致");
        }
        var report = new OfflineEvaluationReport(runId, hashes.canonical(), RubricEvaluationService.VERSION, generationModel,
                judgeModel, elapsed(started), summary, cases, calibration, comparison);
        Path file = output.resolve("rubric-" + runId + ".json");
        objectMapper.writerWithDefaultPrettyPrinter().writeValue(file.toFile(), report);
        log.info("offline_agent_evaluation_completed summary={} report={}", summary, file.toAbsolutePath());
    }

    /** 复用纯 Java AblationRunner 执行同预算分组消融（R0/R1/R2/R3）与 4 题校准强门禁。 */
    public AblationReport runAblation(AblationRunner.AblationInput input,
                                      dev.langchain4j.model.chat.ChatModel generationChatModel,
                                      dev.langchain4j.model.chat.ChatModel judgeChatModel) throws Exception {
        byte[] serialized = objectMapper.writeValueAsBytes(input);
        String datasetHash = DatasetHashes.from(serialized).canonical();
        return new AblationRunner(objectMapper).execute(
                input, datasetHash, "SPRING_DELEGATED",
                generationModel, judgeModel,
                generationChatModel, judgeChatModel,
                AblationRunner.CalibrationSource.bundled());
    }

    CaseResult generateAndScore(long taskId, GoldenTask task) {
        long start = System.nanoTime();
        String traceId = telemetry.start(taskId, task.context().userGoal(), task.mode());
        AgentState state;
        Stage generation;
        try {
            state = agentLoopService.run(null, task.context(), modes.of(task.mode()));
            if (state == null || state.result() == null) throw new IllegalStateException("缺少产物");
            generation = stage(start);
        } catch (RuntimeException e) {
            return new CaseResult(task.name(), task.mode(), Status.GENERATION_FAILED,
                    e.getClass().getSimpleName(), Map.of(), stage(start), null, null);
        } finally {
            telemetry.flush(traceId);
            telemetry.clear();
        }
        return score(taskId, task, state, generation);
    }

    private CaseResult score(long taskId, GoldenTask task, AgentState state, Stage generation) {
        Map<String, Object> metrics = evaluationService.evaluate(task.context(), state);
        double keywords = keywordCoverage(state.result().toMarkdown(), task.expectedKeywords());
        metrics.put("keywordCoverage", keywords);
        metrics.put("legacyPassed", Boolean.TRUE.equals(metrics.get("structuredValid"))
                && ((Number) metrics.get("claimEvidenceSupportRate")).doubleValue() >= 0.8 && keywords >= 0.8);
        if (task.rubric() == null) {
            return new CaseResult(task.name(), task.mode(), Status.SKIPPED_NO_RUBRIC,
                    null, metrics, generation, null, null);
        }
        ModeProfile profile = modes.of(task.mode());
        long start = System.nanoTime();
        String traceId = telemetry.start(taskId, "judge:" + task.context().userGoal(), task.mode());
        try {
            var judgment = judge.judge(task.context(), state.result(), profile, task.rubric());
            var result = scorer.evaluate(state.result(), profile, metrics, judgment);
            return new CaseResult(task.name(), task.mode(), Status.SCORED,
                    null, metrics, generation, stage(start), result);
        } catch (RuntimeException | JsonProcessingException e) {
            return new CaseResult(task.name(), task.mode(), Status.JUDGE_FAILED,
                    e.getClass().getSimpleName(), metrics, generation, stage(start), null);
        } finally {
            telemetry.flush(traceId);
            telemetry.clear();
        }
    }

    private Stage stage(long start) {
        return new Stage(elapsed(start), telemetry.currentModelUsage());
    }

    private static long elapsed(long start) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    }

    private double keywordCoverage(String output, List<String> expectedKeywords) {
        if (expectedKeywords.isEmpty()) return 1;
        String normalized = output.toLowerCase(Locale.ROOT);
        long hits = expectedKeywords.stream()
                .map(keyword -> keyword.toLowerCase(Locale.ROOT))
                .filter(normalized::contains)
                .count();
        return (double) hits / expectedKeywords.size();
    }

    public record GoldenTask(String name, VideoContext context, List<String> expectedKeywords,
                             AnalysisMode mode, RubricDefinition rubric) {
        public GoldenTask(String name, VideoContext context, List<String> expectedKeywords) {
            this(name, context, expectedKeywords, AnalysisMode.GENERAL, null);
        }

        public GoldenTask {
            if (name == null || name.isBlank()) throw new IllegalArgumentException("task name is required");
            if (context == null) throw new IllegalArgumentException("task context is required");
            expectedKeywords = expectedKeywords == null ? List.of() : List.copyOf(expectedKeywords);
            mode = mode == null ? AnalysisMode.GENERAL : mode;
        }
    }

    record ReferenceAnswer(String name, String taskName, AnalysisResult answer,
                           boolean expectedPass, List<String> expectedCriticalErrors) {
        ReferenceAnswer {
            expectedCriticalErrors = List.copyOf(expectedCriticalErrors);
        }

        boolean matches(RubricEvaluationResult result) {
            return result.passed() == expectedPass
                    && Set.copyOf(expectedCriticalErrors).equals(Set.copyOf(result.criticalErrors()))
                    && (expectedCriticalErrors.isEmpty() || result.faithfulness().score() < 3);
        }
    }
}
