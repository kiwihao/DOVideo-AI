package com.example.server.service;

import com.example.server.dto.AnalysisMode;
import com.example.server.dto.TaskEvent;
import com.example.server.dto.TaskStage;
import com.example.server.dto.TaskStatus;
import com.example.server.utils.AnalysisTaskKeys;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Supplier;

/**
 * 后端阶段变化发布到这里，SSE 订阅者通过缓冲串行发送器保证：
 * 1) 先注册订阅再读取初始快照，消除订阅-发布竞态窗口；
 * 2) Pub/Sub 作为唤醒信号触发权威快照重读或按单调 seq 过滤乱序/迟到的 QUEUED；
 * 3) 心跳周期同时做权威状态对账，兜底 Redis 通知丢失，终态只关闭一次。
 */
@Service
public class TaskEventService implements MessageListener {

    public static final String ANALYSIS = "analysis";
    public static final String TRANSCRIPTION = "transcription";
    public static final String REDIS_CHANNEL = "dovideo:task-events";

    private static final Logger log = LoggerFactory.getLogger(TaskEventService.class);
    private static final long STREAM_TIMEOUT_MS = 30 * 60 * 1000L;

    private final ConcurrentHashMap<String, CopyOnWriteArrayList<Subscription>> subscribers =
            new ConcurrentHashMap<>();
    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;

    public TaskEventService(StringRedisTemplate redisTemplate, ObjectMapper objectMapper) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
    }

    public SseEmitter subscribe(Long mediaId,
                                String type,
                                String goal,
                                TaskStatus initialStatus,
                                TaskStage stage) {
        return subscribe(mediaId, type, goal, AnalysisMode.GENERAL, initialStatus, stage);
    }

    public SseEmitter subscribe(Long mediaId,
                                String type,
                                String goal,
                                AnalysisMode mode,
                                TaskStatus initialStatus,
                                TaskStage stage) {
        TaskStatus enriched = initialStatus.withMeta(stage, initialStatus.messageId(), initialStatus.revisionId(), initialStatus.seq());
        return subscribe(mediaId, type, goal, mode, () -> enriched, false);
    }

    /**
     * 先注册缓冲订阅与回调，再执行 {@code snapshotSupplier} 读取一致的权威快照，
     * 并在串行发送器内按 seq 排空快照期间到达的新事件。
     */
    public SseEmitter subscribe(Long mediaId,
                                String type,
                                String goal,
                                AnalysisMode mode,
                                Supplier<TaskStatus> snapshotSupplier) {
        return subscribe(mediaId, type, goal, mode, snapshotSupplier, true);
    }

    private SseEmitter subscribe(Long mediaId,
                                 String type,
                                 String goal,
                                 AnalysisMode mode,
                                 Supplier<TaskStatus> snapshotSupplier,
                                 boolean authoritativeReconcile) {
        String key = key(mediaId, type, goal, mode);
        SseEmitter emitter = createEmitter();
        Subscription subscription = new Subscription(
                key, emitter, authoritativeReconcile ? snapshotSupplier : null);
        subscribers.computeIfAbsent(key, ignored -> new CopyOnWriteArrayList<>()).add(subscription);
        emitter.onCompletion(() -> remove(key, subscription));
        emitter.onTimeout(() -> remove(key, subscription));
        emitter.onError(error -> remove(key, subscription));

        TaskStatus initialStatus;
        try {
            initialStatus = snapshotSupplier.get();
        } catch (RuntimeException e) {
            remove(key, subscription);
            throw e;
        }
        subscription.initialize(TaskEvent.of(initialStatus, initialStatus.stage()));
        return emitter;
    }

    protected SseEmitter createEmitter() {
        return new SseEmitter(STREAM_TIMEOUT_MS);
    }

    public void publishAnalysis(Long mediaId, String goal, TaskStatus status, TaskStage stage) {
        publishAnalysis(mediaId, goal, AnalysisMode.GENERAL, status, stage);
    }

    public void publishAnalysis(Long mediaId,
                                String goal,
                                AnalysisMode mode,
                                TaskStatus status,
                                TaskStage stage) {
        publish(key(mediaId, ANALYSIS, goal, mode), TaskEvent.of(status, stage));
    }

    public void publishTranscription(Long mediaId, TaskStatus status, TaskStage stage) {
        publish(key(mediaId, TRANSCRIPTION, "", AnalysisMode.GENERAL), TaskEvent.of(status, stage));
    }

    /** 心跳保活并针对权威订阅者做状态对账，兜底丢失的 Pub/Sub 通知。 */
    @Scheduled(fixedDelayString = "${analysis.sse.heartbeat-ms:25000}")
    public void reconcileAll() {
        for (List<Subscription> list : subscribers.values()) {
            for (Subscription sub : list) {
                sub.heartbeatAndReconcile();
            }
        }
    }

    private void publish(String key, TaskEvent event) {
        if (redisTemplate == null) {
            publishLocal(key, event);
            return;
        }
        try {
            String payload = objectMapper.createObjectNode()
                    .put("key", key)
                    .set("event", objectMapper.valueToTree(event))
                    .toString();
            Long receivers = redisTemplate.convertAndSend(REDIS_CHANNEL, payload);
            if (receivers == null || receivers == 0) publishLocal(key, event);
        } catch (RuntimeException e) {
            log.warn("task_event_redis_publish_failed key={}", key, e);
            publishLocal(key, event);
        }
    }

    @Override
    public void onMessage(Message message, byte[] pattern) {
        try {
            JsonNode payload = objectMapper.readTree(message.getBody());
            publishLocal(
                    payload.path("key").asText(),
                    objectMapper.treeToValue(payload.path("event"), TaskEvent.class));
        } catch (Exception e) {
            log.warn("task_event_redis_message_invalid", e);
        }
    }

    private void publishLocal(String key, TaskEvent event) {
        List<Subscription> list = subscribers.get(key);
        if (list == null) return;
        list.forEach(sub -> sub.onNotification(event));
    }

    private void remove(String key, Subscription subscription) {
        subscription.markClosed();
        subscribers.computeIfPresent(key, (ignored, list) -> {
            list.remove(subscription);
            return list.isEmpty() ? null : list;
        });
    }

    private String key(Long mediaId, String type, String goal, AnalysisMode mode) {
        String suffix = ANALYSIS.equals(type)
                ? AnalysisTaskKeys.goalDigest(goal, mode)
                : "default";
        return type + ":" + mediaId + ":" + suffix;
    }

    private final class Subscription {
        private final String key;
        private final SseEmitter emitter;
        private final Supplier<TaskStatus> snapshotSupplier;
        private final Deque<TaskEvent> pending = new ArrayDeque<>();
        private boolean initialized;
        private boolean closed;
        private Long lastSeq;
        private TaskEvent lastEvent;

        private Subscription(String key, SseEmitter emitter, Supplier<TaskStatus> snapshotSupplier) {
            this.key = key;
            this.emitter = emitter;
            this.snapshotSupplier = snapshotSupplier;
        }

        private synchronized void initialize(TaskEvent initial) {
            if (closed) return;
            initialized = true;
            // 若初始快照为终态且在读取期间已有新通知入队，先重读权威快照避免用旧 COMPLETED 提前关闭新修订流。
            TaskEvent effectiveInitial = initial;
            if (initial != null && initial.terminal() && !pending.isEmpty() && snapshotSupplier != null) {
                pending.clear();
                try {
                    TaskStatus latest = snapshotSupplier.get();
                    if (latest != null) {
                        effectiveInitial = TaskEvent.of(latest, latest.stage());
                    }
                } catch (RuntimeException e) {
                    log.warn("task_event_init_reconcile_failed key={} errorType={}",
                            key, e.getClass().getSimpleName());
                }
            }
            sendLocked(effectiveInitial, true);
            if (closed) {
                pending.clear();
                return;
            }
            if (!pending.isEmpty()) {
                Deque<TaskEvent> buffered = new ArrayDeque<>(pending);
                pending.clear();
                if (snapshotSupplier != null) {
                    reconcileFromSnapshotLocked();
                } else {
                    while (!buffered.isEmpty() && !closed) {
                        forwardEventLocked(buffered.pollFirst());
                    }
                }
            }
        }

        private synchronized void onNotification(TaskEvent incoming) {
            if (closed) return;
            if (!initialized) {
                pending.addLast(incoming);
                return;
            }
            if (snapshotSupplier != null) {
                // v2 订阅只以 DB 一致快照作为权威来源：
                // 1) 快照读取失败时绝不盲目透传未经校验的原始事件（避免 null-seq 过期 FAILED 终止新运行）；
                // 2) 若快照未变化，仅允许透传同 messageId、非终态、非 QUEUED、序号不回退的阶段提示。
                ReconcileOutcome outcome = reconcileFromSnapshotLocked();
                if (outcome.succeeded() && !outcome.emitted()) {
                    forwardNonTerminalStageIfConsistentLocked(incoming, outcome.snapshot());
                }
                return;
            }
            forwardEventLocked(incoming);
        }

        private synchronized void heartbeatAndReconcile() {
            if (closed || !initialized) return;
            if (snapshotSupplier != null && reconcileFromSnapshotLocked().emitted()) {
                return;
            }
            try {
                emitter.send(SseEmitter.event().comment("keepalive"));
            } catch (IOException | IllegalStateException e) {
                closeWithErrorLocked(e);
            }
        }

        private ReconcileOutcome reconcileFromSnapshotLocked() {
            TaskStatus current;
            try {
                current = snapshotSupplier.get();
            } catch (RuntimeException e) {
                log.warn("task_event_reconcile_failed key={} errorType={}", key, e.getClass().getSimpleName());
                return new ReconcileOutcome(false, false, null);
            }
            if (current == null) {
                return new ReconcileOutcome(true, false, null);
            }
            TaskEvent next = TaskEvent.of(current, current.stage());
            if (!shouldEmit(next)) {
                return new ReconcileOutcome(true, false, next);
            }
            sendLocked(next, false);
            return new ReconcileOutcome(true, true, next);
        }

        private void forwardNonTerminalStageIfConsistentLocked(TaskEvent incoming, TaskEvent authoritative) {
            if (incoming == null || authoritative == null) return;
            // 终态和 QUEUED 只能由 DB 权威快照发出，绝不透传原始 Pub/Sub 帧。
            if (incoming.terminal() || incoming.state() == TaskStatus.State.QUEUED) return;
            if (authoritative.terminal() || authoritative.state() != TaskStatus.State.PROCESSING) return;
            if (authoritative.messageId() != null && !Objects.equals(authoritative.messageId(), incoming.messageId())) {
                return;
            }
            if (lastSeq != null && incoming.seq() != null && incoming.seq() < lastSeq) {
                return;
            }
            forwardEventLocked(incoming);
        }

        private void forwardEventLocked(TaskEvent incoming) {
            if (!shouldEmit(incoming)) return;
            sendLocked(incoming, false);
        }

        private boolean shouldEmit(TaskEvent candidate) {
            if (candidate == null) return false;
            if (lastEvent == null) return true;
            // 严格拒绝低序号/旧消息以及终态之后的任何延迟事件。
            if (lastEvent.terminal()) return false;
            if (lastSeq != null && candidate.seq() != null && candidate.seq() < lastSeq) {
                return false;
            }
            // 拒绝迟到的 QUEUED 覆盖已进入 PROCESSING/终态 的连接（同 messageId）。
            if (candidate.state() == TaskStatus.State.QUEUED
                    && lastEvent.state() == TaskStatus.State.PROCESSING
                    && Objects.equals(candidate.messageId(), lastEvent.messageId())
                    && (candidate.seq() == null || lastSeq == null || candidate.seq() <= lastSeq)) {
                return false;
            }
            if (lastSeq != null && candidate.seq() != null && candidate.seq().equals(lastSeq)
                    && candidate.state() == lastEvent.state()
                    && candidate.stage() == lastEvent.stage()
                    && Objects.equals(candidate.message(), lastEvent.message())) {
                return false;
            }
            return !candidate.equals(lastEvent);
        }

        private void sendLocked(TaskEvent event, boolean force) {
            if (closed) return;
            if (!force && !shouldEmit(event)) return;
            try {
                emitter.send(SseEmitter.event().name("task-status").data(event));
                lastEvent = event;
                if (event.seq() != null) lastSeq = event.seq();
                if (event.terminal()) {
                    // 终态关闭前，若仍有未消费通知且存在权威快照源，再核对一次以防新修订刚好落库。
                    if (!pending.isEmpty() && snapshotSupplier != null) {
                        pending.clear();
                        try {
                            TaskStatus latest = snapshotSupplier.get();
                            if (latest != null) {
                                TaskEvent newer = TaskEvent.of(latest, latest.stage());
                                if (!newer.terminal()
                                        && (newer.seq() == null || lastSeq == null || newer.seq() > lastSeq)) {
                                    emitter.send(SseEmitter.event().name("task-status").data(newer));
                                    lastEvent = newer;
                                    if (newer.seq() != null) lastSeq = newer.seq();
                                    return;
                                }
                            }
                        } catch (RuntimeException ignored) {
                        }
                    }
                    closed = true;
                    remove(key, this);
                    emitter.complete();
                }
            } catch (IOException | IllegalStateException e) {
                closeWithErrorLocked(e);
            }
        }

        private void closeWithErrorLocked(Exception e) {
            if (closed) return;
            closed = true;
            remove(key, this);
            try {
                emitter.completeWithError(e);
            } catch (RuntimeException ignored) {
            }
            log.debug("task_event_stream_closed key={}", key);
        }

        private synchronized void markClosed() {
            closed = true;
        }
    }

    private record ReconcileOutcome(boolean succeeded, boolean emitted, TaskEvent snapshot) { }
}
