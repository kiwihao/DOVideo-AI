package com.example.server.service;

import com.example.server.dto.AgentState;
import com.example.server.dto.AnalysisMode;
import com.example.server.dto.AnalysisRunRecord;
import com.example.server.dto.AnalysisRunRecord.RunToken;
import com.example.server.dto.TaskStage;
import com.example.server.utils.AnalysisTaskKeys;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.DoubleAdder;
import java.util.concurrent.atomic.LongAdder;

@Service
public class AgentTelemetry {

    private static final Logger log = LoggerFactory.getLogger(AgentTelemetry.class);
    private static final int MAX_TRACES = 500;
    private static final Duration TRACE_TTL = Duration.ofDays(7);

    private final Map<String, TraceData> traces = new ConcurrentHashMap<>();
    private final Map<String, String> latestTraceByTask = new ConcurrentHashMap<>();
    private final Object traceLifecycle = new Object();
    private final ThreadLocal<TraceData> currentTrace = new ThreadLocal<>();
    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;
    private final AgentCheckpointService checkpointService;

    public AgentTelemetry(StringRedisTemplate redisTemplate, ObjectMapper objectMapper) {
        this(redisTemplate, objectMapper, null);
    }

    @Autowired
    public AgentTelemetry(StringRedisTemplate redisTemplate,
                          ObjectMapper objectMapper,
                          @Autowired(required = false) AgentCheckpointService checkpointService) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
        this.checkpointService = checkpointService;
    }

    public String start(Long taskId, String goal) {
        return start(taskId, goal, AnalysisMode.GENERAL);
    }

    public String start(Long taskId, String goal, AnalysisMode mode) {
        AnalysisMode resolvedMode = mode == null ? AnalysisMode.GENERAL : mode;
        String goalDigest = AnalysisTaskKeys.goalDigest(goal, resolvedMode);
        String taskKey = taskKey(taskId, goalDigest);
        String traceId = UUID.randomUUID().toString();
        TraceData trace = new TraceData(traceId, taskId, goalDigest, taskKey, resolvedMode, null, null, null, 1L);
        synchronized (traceLifecycle) {
            traces.put(traceId, trace);
            latestTraceByTask.put(taskKey, traceId);
            switchBinding(trace);
            evictCompletedTraces();
        }
        persistRedis(trace);
        log.info("agent_trace traceId={} taskId={} stage=START status=SUCCESS", traceId, taskId);
        return traceId;
    }

    /**
     * 在消费者完成 DB claim 且排除重复投递之后调用：按 messageId 加载持久化 Trace，
     * 保留稳定 traceId、累计用量/决策/时间线，将未终结的旧尝试标为 INTERRUPTED，
     * 并将中断前仅记录了 START 的在途模型请求诚实标为 UNKNOWN，再追加新 attempt(attemptId=fence)。
     */
    public String openOrResume(RunToken token) {
        if (token == null) throw new IllegalArgumentException("RunToken is required");
        String taskKey = taskKey(token.mediaId(), token.goalDigest());
        Map<String, Object> existing = checkpointService == null
                ? null
                : checkpointService.loadTraceDb(token.mediaId(), token.goalDigest(), token.messageId());
        TraceData trace;
        if (existing != null && !existing.isEmpty()) {
            trace = TraceData.restore(existing, token, taskKey, objectMapper);
        } else {
            trace = new TraceData(
                    UUID.randomUUID().toString(),
                    token.mediaId(),
                    token.goalDigest(),
                    taskKey,
                    token.mode(),
                    token.messageId(),
                    token.revisionId(),
                    token.generation(),
                    token.fence());
        }
        synchronized (traceLifecycle) {
            traces.put(trace.traceId, trace);
            latestTraceByTask.put(taskKey, trace.traceId);
            switchBinding(trace);
            evictCompletedTraces();
        }
        persistDurable(token, TaskStage.CONSUMING, trace);
        persistRedis(trace);
        log.info("agent_trace traceId={} taskId={} messageId={} attemptId={} stage=OPEN_OR_RESUME status=SUCCESS",
                trace.traceId, token.mediaId(), token.messageId(), token.fence());
        return trace.traceId;
    }

    public void bind(String traceId) {
        synchronized (traceLifecycle) {
            switchBinding(traceId == null ? null : traces.get(traceId));
            evictCompletedTraces();
        }
    }

    public void clear() {
        bind(null);
    }

    private void switchBinding(TraceData next) {
        TraceData previous = currentTrace.get();
        if (previous == next) return;
        if (previous != null) previous.bindings--;
        if (next == null) {
            currentTrace.remove();
        } else {
            next.bindings++;
            currentTrace.set(next);
        }
    }

    /** Keep all live attempts even if they temporarily exceed the in-memory history limit. */
    private void evictCompletedTraces() {
        while (traces.size() > MAX_TRACES) {
            TraceData oldest = traces.values().stream()
                    .filter(trace -> trace.bindings == 0)
                    .min(Comparator.comparing(trace -> trace.startedAt)).orElse(null);
            if (oldest == null) return;
            traces.remove(oldest.traceId, oldest);
            latestTraceByTask.remove(oldest.taskKey, oldest.traceId);
        }
    }

    public void flush(String traceId) {
        TraceData trace = traces.get(traceId);
        if (trace != null) persistRedis(trace);
    }

    public void flushCurrent(RunToken token, TaskStage stage) {
        TraceData trace = currentTrace.get();
        if (trace == null) return;
        persistDurable(token, stage, trace);
        persistRedis(trace);
    }

    public Map<String, Object> snapshotCurrent() {
        TraceData trace = currentTrace.get();
        return trace == null ? null : trace.snapshot();
    }

    public long currentCumulativeElapsedMs() {
        TraceData trace = currentTrace.get();
        return trace == null ? 0L : trace.cumulativeElapsedMs();
    }

    public void updateDraftMeta(long draftVersion, String contextVersion) {
        TraceData trace = currentTrace.get();
        if (trace == null) return;
        trace.draftVersion = draftVersion;
        if (contextVersion != null && !contextVersion.isBlank()) {
            trace.contextVersion = contextVersion;
        }
    }

    public void markAttemptFinished(String status) {
        TraceData trace = currentTrace.get();
        if (trace == null) return;
        trace.finishCurrentAttempt(status);
        persistRedis(trace);
    }

    /**
     * 每条恢复草稿在每次消费者尝试内仅记录并落盘一次 criticCheckpointResumes，
     * 必须在发起 Critic 模型调用之前完成持久化。
     */
    public boolean recordDraftResumed(RunToken token,
                                      int round,
                                      long draftVersion,
                                      String contextVersion,
                                      List<String> selectedIds) {
        TraceData trace = currentTrace.get();
        if (trace == null) return false;
        if (!trace.markResumedDraftOnce(draftVersion)) return false;
        trace.draftVersion = draftVersion;
        if (contextVersion != null) trace.contextVersion = contextVersion;
        trace.increment("criticCheckpointResumes", 1);
        trace.markCurrentAttemptResumed();
        trace.appendTimeline(
                "DRAFT_RESUME", "CRITIC", null, round, draftVersion,
                selectedIds, List.of(), "RESUMED", 0L, null);
        if (token != null) {
            persistDurable(token, TaskStage.EXECUTOR_COMPLETED, trace);
        }
        persistRedis(trace);
        return true;
    }

    public void recordRejection(RunToken token,
                                TaskStage stage,
                                String reasonCode,
                                int round,
                                Long draftVersion,
                                String detail) {
        TraceData trace = currentTrace.get();
        if (trace == null) return;
        trace.appendTimeline(
                stage == null ? "REJECTED" : stage.name(),
                "GUARD",
                null,
                round,
                draftVersion,
                List.of(),
                List.of(),
                reasonCode,
                0L,
                detail);
        if (token != null) {
            persistDurable(token, stage, trace);
        }
        persistRedis(trace);
    }

    public void recordModelRequestStart(String stage, String requestId) {
        TraceData trace = currentTrace.get();
        if (trace == null || requestId == null || requestId.isBlank()) return;
        trace.appendRequestStart(stage, requestId);
        if (trace.activeToken != null) {
            persistDurable(trace.activeToken, TaskStage.AGENT_LOOP, trace);
        }
        persistRedis(trace);
    }

    public void recordModelRequestEnd(String stage, String requestId, String outcome, long durationMs) {
        TraceData trace = currentTrace.get();
        if (trace == null || requestId == null || requestId.isBlank()) return;
        trace.appendRequestEnd(stage, requestId, outcome, durationMs);
        if (trace.activeToken != null) {
            persistDurable(trace.activeToken, TaskStage.AGENT_LOOP, trace);
        }
        persistRedis(trace);
    }

    /**
     * 将模型请求成功终态与估算用量/调用计数在同一次持久写入中原子落盘，
     * 防止在写 SUCCESS 后、记用量前崩溃导致重启后恢复出偏低用量。
     */
    public void recordModelRequestSucceeded(String stage,
                                            String requestId,
                                            String prompt,
                                            String response,
                                            double inputPricePerMillion,
                                            double outputPricePerMillion,
                                            long startedNanos,
                                            long durationMs) {
        TraceData trace = currentTrace.get();
        if (trace == null) return;
        long inputTokens = estimateTokens(prompt);
        long outputTokens = estimateTokens(response);
        trace.increment("modelCalls", 1);
        trace.incrementAttemptCalls(1);
        trace.incrementRoleCalls(stage, 1);
        trace.increment("inputTokensEstimated", inputTokens);
        trace.increment("outputTokensEstimated", outputTokens);
        trace.estimatedCost.add(
                inputTokens * inputPricePerMillion / 1_000_000D
                        + outputTokens * outputPricePerMillion / 1_000_000D);
        long stageDurationMs = Math.max(0L, (System.nanoTime() - startedNanos) / 1_000_000L);
        trace.stageDurations.merge(stage, stageDurationMs, Long::sum);
        trace.increment(stage + "Calls", 1);
        if (requestId != null && !requestId.isBlank()) {
            trace.appendRequestEnd(stage, requestId, "SUCCESS", durationMs);
        }
        log.info("agent_trace traceId={} taskId={} stage={} durationMs={} status=SUCCESS",
                trace.traceId, trace.taskId, stage, stageDurationMs);
        if (trace.activeToken != null) {
            persistDurable(trace.activeToken, TaskStage.AGENT_LOOP, trace);
        }
        persistRedis(trace);
    }

    /** 将失败或空响应请求的终态与已消耗输入估算用量在同一次持久写入中落盘。 */
    public void recordModelRequestFailed(String stage,
                                         String requestId,
                                         String outcome,
                                         boolean providerStarted,
                                         String prompt,
                                         double inputPricePerMillion,
                                         long durationMs) {
        TraceData trace = currentTrace.get();
        if (trace == null) return;
        if (providerStarted) {
            long inputTokens = estimateTokens(prompt);
            trace.increment("modelCallFailures", 1);
            trace.incrementAttemptCalls(1);
            trace.increment("inputTokensEstimated", inputTokens);
            trace.estimatedCost.add(inputTokens * inputPricePerMillion / 1_000_000D);
        }
        if (requestId != null && !requestId.isBlank()) {
            trace.appendRequestEnd(stage, requestId, outcome, durationMs);
        }
        if (trace.activeToken != null) {
            persistDurable(trace.activeToken, TaskStage.AGENT_LOOP, trace);
        }
        persistRedis(trace);
    }

    public void stage(String traceId, String stage, long startedNanos, boolean success) {
        TraceData trace = traces.get(traceId);
        if (trace == null) return;
        long durationMs = Math.max(0L, (System.nanoTime() - startedNanos) / 1_000_000);
        trace.stageDurations.merge(stage, durationMs, Long::sum);
        trace.increment(stage + "Calls", 1);
        if (!success) trace.increment("failedStages", 1);
        log.info("agent_trace traceId={} taskId={} stage={} durationMs={} status={}",
                traceId, trace.taskId, stage, durationMs, success ? "SUCCESS" : "FAILED");
        persistRedis(trace);
    }

    public void increment(String traceId, String metric, long amount) {
        if (traceId == null) return;
        TraceData trace = traces.get(traceId);
        if (trace != null) trace.increment(metric, amount);
    }

    public void incrementCurrent(String metric, long amount) {
        TraceData trace = currentTrace.get();
        if (trace != null) trace.increment(metric, amount);
    }

    public void valueCurrent(String metric, double value) {
        TraceData trace = currentTrace.get();
        if (trace != null) trace.values.put(metric, value);
    }

    public void failCurrentStage(String stage, long startedNanos) {
        TraceData trace = currentTrace.get();
        if (trace != null) stage(trace.traceId, stage, startedNanos, false);
    }

    public void modelCall(String stage,
                          String prompt,
                          String response,
                          double inputPricePerMillion,
                          double outputPricePerMillion,
                          long startedNanos) {
        TraceData trace = currentTrace.get();
        if (trace == null) return;

        long inputTokens = estimateTokens(prompt);
        long outputTokens = estimateTokens(response);
        trace.increment("modelCalls", 1);
        trace.incrementAttemptCalls(1);
        trace.incrementRoleCalls(stage, 1);
        trace.increment("inputTokensEstimated", inputTokens);
        trace.increment("outputTokensEstimated", outputTokens);
        trace.estimatedCost.add(
                inputTokens * inputPricePerMillion / 1_000_000D
                        + outputTokens * outputPricePerMillion / 1_000_000D);
        stage(trace.traceId, stage, startedNanos, true);
    }

    /** A dispatched request that failed may still have consumed input tokens at the provider. */
    public void modelAttemptFailed(String prompt, double inputPricePerMillion) {
        TraceData trace = currentTrace.get();
        if (trace == null) return;
        long inputTokens = estimateTokens(prompt);
        trace.increment("modelCallFailures", 1);
        trace.incrementAttemptCalls(1);
        trace.increment("inputTokensEstimated", inputTokens);
        trace.estimatedCost.add(inputTokens * inputPricePerMillion / 1_000_000D);
    }

    public void decision(AgentState.Decision decision) {
        TraceData trace = currentTrace.get();
        if (trace != null && traces.get(trace.traceId) == trace) {
            trace.decisions.add(decision);
            trace.appendTimeline(
                    "DECISION",
                    "POLICY",
                    null,
                    decision.round(),
                    trace.draftVersion,
                    decision.selectedIds(),
                    decision.addedIds(),
                    decision.stopReason().isEmpty() ? decision.action() : decision.stopReason(),
                    0L,
                    decision.reason());
            persistRedis(trace);
        }
    }

    public BudgetUsage currentUsage() {
        TraceData trace = currentTrace.get();
        return trace == null
                ? new BudgetUsage(0, 0)
                : new BudgetUsage(
                trace.counterValue("inputTokensEstimated")
                        + trace.counterValue("outputTokensEstimated"),
                trace.estimatedCost.sum());
    }

    public record BudgetUsage(long estimatedTokens, double estimatedCost) { }

    ModelUsage currentModelUsage() {
        TraceData trace = currentTrace.get();
        if (trace == null) return new ModelUsage(0, 0, 0, 0, 0);
        return new ModelUsage(trace.counterValue("modelCalls") + trace.counterValue("modelCallFailures"),
                trace.counterValue("modelCallFailures"), trace.counterValue("inputTokensEstimated"),
                trace.counterValue("outputTokensEstimated"), trace.estimatedCost.sum());
    }

    record ModelUsage(long calls, long failedCalls, long inputTokensEstimated,
                      long outputTokensEstimated, double estimatedCost) {
        ModelUsage plus(ModelUsage other) {
            return new ModelUsage(calls + other.calls, failedCalls + other.failedCalls,
                    inputTokensEstimated + other.inputTokensEstimated,
                    outputTokensEstimated + other.outputTokensEstimated, estimatedCost + other.estimatedCost);
        }
    }

    public Map<String, Object> latest(Long taskId, String goal) {
        return latest(taskId, goal, AnalysisMode.GENERAL);
    }

    public Map<String, Object> latest(Long taskId, String goal, AnalysisMode mode) {
        AnalysisMode resolvedMode = mode == null ? AnalysisMode.GENERAL : mode;
        String goalDigest = AnalysisTaskKeys.goalDigest(goal, resolvedMode);
        if (checkpointService != null) {
            try {
                AnalysisRunRecord head = checkpointService.loadRun(taskId, goal, resolvedMode);
                if (head != null && head.messageId() != null) {
                    Map<String, Object> persisted = checkpointService.loadTraceDb(taskId, goalDigest, head.messageId());
                    if (persisted != null && !persisted.isEmpty()) {
                        return persisted;
                    }
                    // 新一代任务尚在 QUEUED / REVISION_PENDING 等待消费时返回空轨迹，绝不回退展示上一代旧轨迹。
                    if (head.isPending()) {
                        return Map.of();
                    }
                }
            } catch (RuntimeException e) {
                log.warn("agent_trace_db_read_failed taskId={} errorType={}", taskId, e.getClass().getSimpleName());
            }
        }
        String taskKey = taskKey(taskId, goalDigest);
        String traceId = latestTraceByTask.get(taskKey);
        TraceData trace = traceId == null ? null : traces.get(traceId);
        if (trace != null) return trace.snapshot();
        if (redisTemplate == null) return Map.of();
        try {
            if (traceId == null) {
                traceId = redisTemplate.opsForValue().get(latestTraceKey(taskId, goalDigest));
            }
            String snapshot = traceId == null ? null : redisTemplate.opsForValue().get(traceKey(traceId));
            return snapshot == null
                    ? Map.of()
                    : objectMapper.readValue(snapshot, new TypeReference<Map<String, Object>>() { });
        } catch (Exception e) {
            log.warn("agent_trace_read_failed taskId={} errorType={}", taskId, e.getClass().getSimpleName());
            return Map.of();
        }
    }

    public void deleteTask(Long taskId) {
        String prefix = taskId + ":";
        Set<String> traceIds = new HashSet<>();
        latestTraceByTask.entrySet().removeIf(entry -> {
            if (!entry.getKey().startsWith(prefix)) return false;
            traceIds.add(entry.getValue());
            return true;
        });
        if (redisTemplate == null) {
            traceIds.forEach(traces::remove);
            return;
        }
        try {
            Set<String> latestKeys = redisTemplate.opsForSet().members(traceIndexKey(taskId));
            if (latestKeys != null) {
                for (String latestKey : latestKeys) {
                    String traceId = redisTemplate.opsForValue().get(latestKey);
                    if (traceId != null) traceIds.add(traceId);
                }
                redisTemplate.delete(latestKeys);
            }
            traceIds.forEach(traceId -> redisTemplate.delete(traceKey(traceId)));
            redisTemplate.delete(traceIndexKey(taskId));
        } catch (RuntimeException e) {
            log.warn("agent_trace_cleanup_failed taskId={} errorType={}", taskId, e.getClass().getSimpleName());
        }
        traceIds.forEach(traces::remove);
    }

    private void persistDurable(RunToken token, TaskStage stage, TraceData trace) {
        if (checkpointService == null || token == null || trace == null) return;
        trace.activeToken = token;
        // 关键持久化审计写（恢复计数、请求 START、成功终态+用量）严格 Fail-Closed：
        // 绝不静默吞掉 DB 异常导致无审计记录即外发模型调用；仅 Redis 缓存保留 best-effort。
        checkpointService.saveTraceFenced(token, stage, trace.snapshot());
    }

    private void persistRedis(TraceData trace) {
        if (redisTemplate == null) return;
        try {
            redisTemplate.opsForValue().set(
                    traceKey(trace.traceId), objectMapper.writeValueAsString(trace.snapshot()), TRACE_TTL);
            String latestKey = latestTraceKey(trace.taskId, trace.goalDigest);
            redisTemplate.opsForValue().set(latestKey, trace.traceId, TRACE_TTL);
            redisTemplate.opsForSet().add(traceIndexKey(trace.taskId), latestKey);
            redisTemplate.expire(traceIndexKey(trace.taskId), TRACE_TTL);
        } catch (Exception e) {
            log.warn("agent_trace_persist_failed traceId={} taskId={} errorType={}",
                    trace.traceId, trace.taskId, e.getClass().getSimpleName());
        }
    }

    private String traceKey(String traceId) {
        return "agent:trace:" + traceId;
    }

    private String latestTraceKey(Long taskId, String goalDigest) {
        return "agent:trace:task:" + taskId + ":" + goalDigest;
    }

    private String traceIndexKey(Long taskId) {
        return "agent:trace:task:" + taskId + ":goals";
    }

    private String taskKey(Long taskId, String goalDigest) {
        return taskId + ":" + goalDigest;
    }

    private long estimateTokens(String text) {
        if (text == null || text.isEmpty()) return 0;
        long nonAscii = text.codePoints().filter(codePoint -> codePoint > 127).count();
        long ascii = text.codePoints().count() - nonAscii;
        return Math.max(1, nonAscii + (ascii + 3) / 4);
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record AttemptRecord(
            long attemptId,
            String status,
            String startedAt,
            String finishedAt,
            long durationMs,
            long attemptModelCalls,
            boolean resumedFromDraft
    ) { }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record TimelineEvent(
            long seq,
            String timestamp,
            long attemptId,
            String stage,
            String role,
            String requestId,
            Integer round,
            Long draftVersion,
            List<String> selectedIds,
            List<String> addedIds,
            String outcome,
            Long durationMs,
            String detail
    ) { }

    private static class TraceData {
        private final String traceId;
        private final Long taskId;
        private final String goalDigest;
        private final String taskKey;
        private final AnalysisMode mode;
        private final String messageId;
        private final String revisionId;
        private final Long generation;
        private final long attemptId;
        private final Instant startedAt;
        private final long attemptStartNanos = System.nanoTime();
        private long priorElapsedMs;
        private volatile Long draftVersion;
        private volatile String contextVersion;
        private volatile RunToken activeToken;
        private final Map<String, Long> stageDurations = new ConcurrentHashMap<>();
        private final Map<String, LongAdder> counters = new ConcurrentHashMap<>();
        private final Map<String, LongAdder> callsByRole = new ConcurrentHashMap<>();
        private final Map<String, Double> values = new ConcurrentHashMap<>();
        private final List<AgentState.Decision> decisions = new CopyOnWriteArrayList<>();
        private final List<AttemptRecord> attempts = new CopyOnWriteArrayList<>();
        private final List<TimelineEvent> timeline = new CopyOnWriteArrayList<>();
        private final Set<String> completedRequestIds = ConcurrentHashMap.newKeySet();
        private final Set<String> openRequestIds = ConcurrentHashMap.newKeySet();
        private final Set<Long> resumedDraftVersionsInAttempt = ConcurrentHashMap.newKeySet();
        private final AtomicLong seq = new AtomicLong(0);
        private final LongAdder attemptModelCalls = new LongAdder();
        private final DoubleAdder estimatedCost = new DoubleAdder();
        private int bindings; // Guarded by traceLifecycle.

        private TraceData(String traceId,
                          Long taskId,
                          String goalDigest,
                          String taskKey,
                          AnalysisMode mode,
                          String messageId,
                          String revisionId,
                          Long generation,
                          long attemptId) {
            this(traceId, taskId, goalDigest, taskKey, mode, messageId, revisionId, generation,
                    attemptId, Instant.now(), 0L);
            attempts.add(new AttemptRecord(attemptId, "RUNNING", startedAt.toString(), null, 0L, 0L, false));
        }

        private TraceData(String traceId,
                          Long taskId,
                          String goalDigest,
                          String taskKey,
                          AnalysisMode mode,
                          String messageId,
                          String revisionId,
                          Long generation,
                          long attemptId,
                          Instant startedAt,
                          long priorElapsedMs) {
            this.traceId = traceId;
            this.taskId = taskId;
            this.goalDigest = goalDigest;
            this.taskKey = taskKey;
            this.mode = mode == null ? AnalysisMode.GENERAL : mode;
            this.messageId = messageId;
            this.revisionId = revisionId;
            this.generation = generation;
            this.attemptId = attemptId;
            this.startedAt = startedAt == null ? Instant.now() : startedAt;
            this.priorElapsedMs = Math.max(0L, priorElapsedMs);
        }

        @SuppressWarnings("unchecked")
        private static TraceData restore(Map<String, Object> saved,
                                         RunToken token,
                                         String taskKey,
                                         ObjectMapper mapper) {
            String traceId = saved.get("traceId") instanceof String s && !s.isBlank()
                    ? s : UUID.randomUUID().toString();
            Instant started = parseInstant(saved.get("startedAt"));
            long priorElapsed = asLong(saved.get("cumulativeElapsedMs"), 0L);
            TraceData trace = new TraceData(
                    traceId, token.mediaId(), token.goalDigest(), taskKey,
                    token.mode(), token.messageId(), token.revisionId(),
                    token.generation(), token.fence(), started, priorElapsed);
            trace.activeToken = token;
            if (saved.get("draftVersion") instanceof Number n) trace.draftVersion = n.longValue();
            if (saved.get("contextVersion") instanceof String s) trace.contextVersion = s;
            if (saved.get("estimatedCost") instanceof Number n) trace.estimatedCost.add(n.doubleValue());

            if (saved.get("stageDurationMs") instanceof Map<?, ?> map) {
                map.forEach((k, v) -> trace.stageDurations.put(String.valueOf(k), asLong(v, 0L)));
            }
            if (saved.get("counters") instanceof Map<?, ?> map) {
                map.forEach((k, v) -> trace.increment(String.valueOf(k), asLong(v, 0L)));
            }
            if (saved.get("callsByRole") instanceof Map<?, ?> map) {
                map.forEach((k, v) -> trace.incrementRoleCalls(String.valueOf(k), asLong(v, 0L)));
            }
            if (saved.get("values") instanceof Map<?, ?> map) {
                map.forEach((k, v) -> {
                    if (v instanceof Number n) trace.values.put(String.valueOf(k), n.doubleValue());
                });
            }
            if (saved.get("decisions") instanceof List<?> list) {
                for (Object item : list) {
                    trace.decisions.add(mapper.convertValue(item, AgentState.Decision.class));
                }
            }
            long maxSeq = 0L;
            Map<String, TimelineEvent> startedOpen = new LinkedHashMap<>();
            if (saved.get("timeline") instanceof List<?> list) {
                for (Object item : list) {
                    TimelineEvent ev = mapper.convertValue(item, TimelineEvent.class);
                    trace.timeline.add(ev);
                    if (ev.seq() > maxSeq) maxSeq = ev.seq();
                    if (ev.requestId() != null && !ev.requestId().isBlank()) {
                        if ("START".equals(ev.outcome())) {
                            startedOpen.put(ev.requestId(), ev);
                        } else {
                            startedOpen.remove(ev.requestId());
                            trace.completedRequestIds.add(ev.requestId());
                        }
                    }
                }
            }
            trace.seq.set(maxSeq);
            // 将旧尝试中未终结的运行项标记为 INTERRUPTED，将仅记录了 START 的在途请求标记为 UNKNOWN。
            if (saved.get("attempts") instanceof List<?> list) {
                for (Object item : list) {
                    AttemptRecord attempt = mapper.convertValue(item, AttemptRecord.class);
                    if ("RUNNING".equals(attempt.status())) {
                        trace.attempts.add(new AttemptRecord(
                                attempt.attemptId(),
                                "INTERRUPTED",
                                attempt.startedAt(),
                                Instant.now().toString(),
                                attempt.durationMs(),
                                attempt.attemptModelCalls(),
                                attempt.resumedFromDraft()));
                    } else {
                        trace.attempts.add(attempt);
                    }
                }
            }
            for (TimelineEvent orphaned : startedOpen.values()) {
                trace.timeline.add(new TimelineEvent(
                        trace.seq.incrementAndGet(),
                        Instant.now().toString(),
                        orphaned.attemptId(),
                        orphaned.stage(),
                        orphaned.role(),
                        orphaned.requestId(),
                        orphaned.round(),
                        orphaned.draftVersion(),
                        List.of(),
                        List.of(),
                        "UNKNOWN",
                        null,
                        "interrupted_in_flight"));
                trace.completedRequestIds.add(orphaned.requestId());
            }
            trace.attempts.add(new AttemptRecord(
                    token.fence(), "RUNNING", Instant.now().toString(), null, 0L, 0L, false));
            return trace;
        }

        private static Instant parseInstant(Object raw) {
            if (raw instanceof Instant instant) return instant;
            if (raw instanceof String text && !text.isBlank()) {
                try {
                    return Instant.parse(text);
                } catch (Exception ignored) {
                }
            }
            if (raw instanceof Number n) {
                long v = n.longValue();
                return v > 10_000_000_000L ? Instant.ofEpochMilli(v) : Instant.ofEpochSecond(v);
            }
            return Instant.now();
        }

        private static long asLong(Object raw, long fallback) {
            return raw instanceof Number n ? n.longValue() : fallback;
        }

        private void increment(String metric, long amount) {
            counters.computeIfAbsent(metric, key -> new LongAdder()).add(amount);
        }

        private void incrementAttemptCalls(long amount) {
            attemptModelCalls.add(amount);
            updateCurrentAttempt(a -> new AttemptRecord(
                    a.attemptId(), a.status(), a.startedAt(), a.finishedAt(),
                    currentAttemptElapsedMs(), attemptModelCalls.sum(), a.resumedFromDraft()));
        }

        private void incrementRoleCalls(String role, long amount) {
            if (role == null || role.isBlank()) return;
            callsByRole.computeIfAbsent(role, k -> new LongAdder()).add(amount);
        }

        private boolean markResumedDraftOnce(long version) {
            return resumedDraftVersionsInAttempt.add(version);
        }

        private void markCurrentAttemptResumed() {
            updateCurrentAttempt(a -> new AttemptRecord(
                    a.attemptId(), a.status(), a.startedAt(), a.finishedAt(),
                    currentAttemptElapsedMs(), attemptModelCalls.sum(), true));
        }

        private void finishCurrentAttempt(String status) {
            long elapsed = currentAttemptElapsedMs();
            updateCurrentAttempt(a -> new AttemptRecord(
                    a.attemptId(), status, a.startedAt(), Instant.now().toString(),
                    elapsed, attemptModelCalls.sum(), a.resumedFromDraft()));
        }

        private void updateCurrentAttempt(java.util.function.UnaryOperator<AttemptRecord> updater) {
            if (attempts.isEmpty()) return;
            int idx = attempts.size() - 1;
            AttemptRecord current = attempts.get(idx);
            if (current.attemptId() == attemptId) {
                attempts.set(idx, updater.apply(current));
            }
        }

        private void appendRequestStart(String stage, String requestId) {
            if (!openRequestIds.add(requestId)) return;
            appendTimeline(stage, stage, requestId, null, draftVersion, List.of(), List.of(), "START", null, null);
        }

        private void appendRequestEnd(String stage, String requestId, String outcome, long durationMs) {
            if (!completedRequestIds.add(requestId)) return;
            openRequestIds.remove(requestId);
            appendTimeline(stage, stage, requestId, null, draftVersion, List.of(), List.of(),
                    outcome, Math.max(0L, durationMs), null);
        }

        private void appendTimeline(String stage,
                                    String role,
                                    String requestId,
                                    Integer round,
                                    Long version,
                                    List<String> selectedIds,
                                    List<String> addedIds,
                                    String outcome,
                                    Long durationMs,
                                    String detail) {
            timeline.add(new TimelineEvent(
                    seq.incrementAndGet(),
                    Instant.now().toString(),
                    attemptId,
                    stage,
                    role,
                    requestId,
                    round,
                    version,
                    selectedIds == null ? List.of() : List.copyOf(selectedIds),
                    addedIds == null ? List.of() : List.copyOf(addedIds),
                    outcome,
                    durationMs,
                    detail));
        }

        private long currentAttemptElapsedMs() {
            return Math.max(0L, (System.nanoTime() - attemptStartNanos) / 1_000_000L);
        }

        private long cumulativeElapsedMs() {
            return priorElapsedMs + currentAttemptElapsedMs();
        }

        private long counterValue(String metric) {
            LongAdder value = counters.get(metric);
            return value == null ? 0 : value.sum();
        }

        private Map<String, Object> snapshot() {
            Map<String, Long> counterSnapshot = new LinkedHashMap<>();
            counters.forEach((key, value) -> counterSnapshot.put(key, value.sum()));
            Map<String, Long> roleSnapshot = new LinkedHashMap<>();
            callsByRole.forEach((key, value) -> roleSnapshot.put(key, value.sum()));
            long cumulativeCalls = counterValue("modelCalls") + counterValue("modelCallFailures");

            Map<String, Object> result = new LinkedHashMap<>();
            result.put("traceId", traceId);
            result.put("taskId", taskId);
            result.put("goalDigest", goalDigest);
            result.put("mode", mode.name());
            if (messageId != null) result.put("messageId", messageId);
            if (revisionId != null) result.put("revisionId", revisionId);
            if (generation != null) result.put("generation", generation);
            if (draftVersion != null) result.put("draftVersion", draftVersion);
            if (contextVersion != null) result.put("contextVersion", contextVersion);
            result.put("startedAt", startedAt.toString());
            result.put("cumulativeElapsedMs", cumulativeElapsedMs());
            result.put("cumulativeModelCalls", cumulativeCalls);
            result.put("attemptModelCalls", attemptModelCalls.sum());
            result.put("criticCheckpointResumes", counterValue("criticCheckpointResumes"));
            result.put("callsByRole", roleSnapshot);
            result.put("stageDurationMs", new LinkedHashMap<>(stageDurations));
            result.put("counters", counterSnapshot);
            result.put("decisions", List.copyOf(decisions));
            result.put("attempts", new ArrayList<>(attempts));
            result.put("timeline", new ArrayList<>(timeline));
            result.put("values", new LinkedHashMap<>(values));
            result.put("estimatedCost", estimatedCost.sum());
            return result;
        }
    }
}
