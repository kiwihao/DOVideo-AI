package com.example.server.service;

import com.example.server.dto.AnalysisMode;
import com.example.server.dto.AgentState;
import com.example.server.utils.AnalysisTaskKeys;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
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

    public AgentTelemetry(StringRedisTemplate redisTemplate, ObjectMapper objectMapper) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
    }

    public String start(Long taskId, String goal) {
        return start(taskId, goal, AnalysisMode.GENERAL);
    }

    public String start(Long taskId, String goal, AnalysisMode mode) {
        String goalDigest = AnalysisTaskKeys.goalDigest(goal, mode);
        String taskKey = taskKey(taskId, goalDigest);
        String traceId = UUID.randomUUID().toString();
        TraceData trace = new TraceData(traceId, taskId, goalDigest, taskKey);
        synchronized (traceLifecycle) {
            traces.put(traceId, trace);
            latestTraceByTask.put(taskKey, traceId);
            switchBinding(trace);
            evictCompletedTraces();
        }
        persist(trace);
        log.info("agent_trace traceId={} taskId={} stage=START status=SUCCESS", traceId, taskId);
        return traceId;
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
        if (trace != null) persist(trace);
    }

    public void stage(String traceId, String stage, long startedNanos, boolean success) {
        TraceData trace = traces.get(traceId);
        if (trace == null) return;
        long durationMs = (System.nanoTime() - startedNanos) / 1_000_000;
        trace.stageDurations.merge(stage, durationMs, Long::sum);
        trace.increment(stage + "Calls", 1);
        if (!success) trace.increment("failedStages", 1);
        log.info("agent_trace traceId={} taskId={} stage={} durationMs={} status={}",
                traceId, trace.taskId, stage, durationMs, success ? "SUCCESS" : "FAILED");
        persist(trace);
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
        trace.increment("inputTokensEstimated", inputTokens);
        trace.estimatedCost.add(inputTokens * inputPricePerMillion / 1_000_000D);
    }

    public void decision(AgentState.Decision decision) {
        TraceData trace = currentTrace.get();
        if (trace != null && traces.get(trace.traceId) == trace) {
            trace.decisions.add(decision);
            persist(trace);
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
        String goalDigest = AnalysisTaskKeys.goalDigest(goal, mode);
        String taskKey = taskKey(taskId, goalDigest);
        String traceId = latestTraceByTask.get(taskKey);
        TraceData trace = traceId == null ? null : traces.get(traceId);
        if (trace != null) return trace.snapshot();
        if (redisTemplate == null) return Map.of();
        try {
            if (traceId == null) {
                traceId = redisTemplate.opsForValue().get(
                        latestTraceKey(taskId, goalDigest));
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

    private void persist(TraceData trace) {
        if (redisTemplate == null) return; // Standalone experiment, in-memory trace only.
        try {
            redisTemplate.opsForValue().set(
                    traceKey(trace.traceId), objectMapper.writeValueAsString(trace.snapshot()), TRACE_TTL);
            String latestKey = latestTraceKey(trace.taskId, trace.goalDigest);
            redisTemplate.opsForValue().set(
                    latestKey, trace.traceId, TRACE_TTL);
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

    private static class TraceData {
        private final String traceId;
        private final Long taskId;
        private final String goalDigest;
        private final String taskKey;
        private final Instant startedAt = Instant.now();
        private final Map<String, Long> stageDurations = new ConcurrentHashMap<>();
        private final Map<String, LongAdder> counters = new ConcurrentHashMap<>();
        private final Map<String, Double> values = new ConcurrentHashMap<>();
        private final List<AgentState.Decision> decisions = new CopyOnWriteArrayList<>();
        private final DoubleAdder estimatedCost = new DoubleAdder();
        private int bindings; // Guarded by traceLifecycle.

        private TraceData(String traceId, Long taskId, String goalDigest, String taskKey) {
            this.traceId = traceId;
            this.taskId = taskId;
            this.goalDigest = goalDigest;
            this.taskKey = taskKey;
        }

        private void increment(String metric, long amount) {
            counters.computeIfAbsent(metric, key -> new LongAdder()).add(amount);
        }

        private long counterValue(String metric) {
            LongAdder value = counters.get(metric);
            return value == null ? 0 : value.sum();
        }

        private Map<String, Object> snapshot() {
            Map<String, Long> counterSnapshot = new LinkedHashMap<>();
            counters.forEach((key, value) -> counterSnapshot.put(key, value.sum()));
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("traceId", traceId);
            result.put("taskId", taskId);
            result.put("goalDigest", goalDigest);
            result.put("startedAt", startedAt);
            result.put("stageDurationMs", new LinkedHashMap<>(stageDurations));
            result.put("counters", counterSnapshot);
            result.put("decisions", List.copyOf(decisions));
            result.put("values", new LinkedHashMap<>(values));
            result.put("estimatedCost", estimatedCost.sum());
            return result;
        }
    }
}
