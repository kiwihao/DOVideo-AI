package com.example.server.service;

import com.example.server.dto.AnalysisMode;
import com.example.server.dto.TaskEvent;
import com.example.server.dto.TaskStage;
import com.example.server.dto.TaskStatus;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.web.servlet.mvc.method.annotation.ResponseBodyEmitter;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/** SSE_RECONNECT: 订阅竞态缓冲、乱序/迟到 QUEUED 拦截、终态单次关闭与心跳对账。 */
class TaskEventServiceTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void publishDuringSnapshot() {
        List<RecordingSseEmitter> created = new ArrayList<>();
        TaskEventService service = new TaskEventService(null, mapper) {
            @Override
            protected SseEmitter createEmitter() {
                RecordingSseEmitter emitter = new RecordingSseEmitter();
                created.add(emitter);
                return emitter;
            }
        };

        AtomicReference<TaskStatus> dbHead = new AtomicReference<>(
                TaskStatus.of(TaskStatus.State.PROCESSING, "Executor 草稿已保存，等待 Critic 核验")
                        .withMeta(TaskStage.EXECUTOR_COMPLETED, "m1", null, 2L));
        AtomicInteger calls = new AtomicInteger();

        service.subscribe(1L, TaskEventService.ANALYSIS, "核验", AnalysisMode.GENERAL, () -> {
            if (calls.incrementAndGet() == 1) {
                // 在初始快照读取尚未返回期间，后端提交了 COMPLETED 并推送事件：
                // 订阅者必须已经注册在先，缓冲并在初始化完成后排空终态，绝不丢事件。
                TaskStatus initial = dbHead.get();
                TaskStatus done = TaskStatus.completed("# 报告").withMeta(TaskStage.COMPLETED, "m1", null, 3L);
                dbHead.set(done);
                service.publishAnalysis(1L, "核验", AnalysisMode.GENERAL, done, TaskStage.COMPLETED);
                return initial;
            }
            return dbHead.get();
        });

        RecordingSseEmitter emitter = created.getFirst();
        assertEquals(2, emitter.events.size());
        assertEquals(TaskStatus.State.PROCESSING, emitter.events.get(0).state());
        assertEquals(2L, emitter.events.get(0).seq());
        assertEquals(TaskStatus.State.COMPLETED, emitter.events.get(1).state());
        assertEquals(3L, emitter.events.get(1).seq());
        assertEquals(1, emitter.completeCount.get());
    }

    @Test
    void delayedTerminal() {
        List<RecordingSseEmitter> created = new ArrayList<>();
        TaskEventService service = new TaskEventService(null, mapper) {
            @Override
            protected SseEmitter createEmitter() {
                RecordingSseEmitter emitter = new RecordingSseEmitter();
                created.add(emitter);
                return emitter;
            }
        };

        TaskStatus initial = TaskStatus.of(TaskStatus.State.PROCESSING, "Critic 正在核验")
                .withMeta(TaskStage.CRITIC_STARTED, "m2", null, 5L);
        service.subscribe(2L, TaskEventService.ANALYSIS, "核验", AnalysisMode.GENERAL, initial, TaskStage.CRITIC_STARTED);

        // 迟到的低 seq QUEUED 事件必须被丢弃，不能回退前端状态。
        service.publishAnalysis(2L, "核验", AnalysisMode.GENERAL,
                TaskStatus.of(TaskStatus.State.QUEUED, "迟到的入队").withMeta(TaskStage.QUEUED, "m2", null, 1L),
                TaskStage.QUEUED);
        RecordingSseEmitter emitter = created.getFirst();
        assertEquals(1, emitter.events.size());
        assertEquals(TaskStatus.State.PROCESSING, emitter.events.getFirst().state());

        // 终态到达时发送一次并关闭连接；后续延迟事件不再发送、不再二次 complete。
        TaskStatus done = TaskStatus.completed("# 完成").withMeta(TaskStage.COMPLETED, "m2", null, 6L);
        service.publishAnalysis(2L, "核验", AnalysisMode.GENERAL, done, TaskStage.COMPLETED);
        service.publishAnalysis(2L, "核验", AnalysisMode.GENERAL, done, TaskStage.COMPLETED);
        assertEquals(2, emitter.events.size());
        assertEquals(TaskStatus.State.COMPLETED, emitter.events.getLast().state());
        assertEquals(1, emitter.completeCount.get());
    }

    @Test
    void heartbeatReconciles() {
        List<RecordingSseEmitter> created = new ArrayList<>();
        TaskEventService service = new TaskEventService(null, mapper) {
            @Override
            protected SseEmitter createEmitter() {
                RecordingSseEmitter emitter = new RecordingSseEmitter();
                created.add(emitter);
                return emitter;
            }
        };

        AtomicReference<TaskStatus> dbHead = new AtomicReference<>(
                TaskStatus.of(TaskStatus.State.PROCESSING, "Executor 草稿已保存，等待 Critic 核验")
                        .withMeta(TaskStage.EXECUTOR_COMPLETED, "m3", null, 2L));
        service.subscribe(3L, TaskEventService.ANALYSIS, "核验", AnalysisMode.GENERAL, dbHead::get);
        RecordingSseEmitter emitter = created.getFirst();
        assertEquals(1, emitter.events.size());

        // 首次心跳无变化 -> 发送 keepalive 注释帧，不关闭。
        service.reconcileAll();
        assertEquals(1, emitter.events.size());
        assertEquals(1, emitter.keepaliveCount.get());
        assertEquals(0, emitter.completeCount.get());

        // 模拟 Redis Pub/Sub 通知丢失，但 DB 已提交终态：下次心跳对账必须补发 COMPLETED 并关闭流。
        dbHead.set(TaskStatus.completed("# 最终报告").withMeta(TaskStage.COMPLETED, "m3", null, 4L));
        service.reconcileAll();
        assertEquals(2, emitter.events.size());
        assertEquals(TaskStatus.State.COMPLETED, emitter.events.getLast().state());
        assertEquals(4L, emitter.events.getLast().seq());
        assertEquals(1, emitter.completeCount.get());
    }

    @Test
    void staleNullSeqFailedCannotTerminateReconciledRun() {
        List<RecordingSseEmitter> created = new ArrayList<>();
        TaskEventService service = new TaskEventService(null, mapper) {
            @Override
            protected SseEmitter createEmitter() {
                RecordingSseEmitter emitter = new RecordingSseEmitter();
                created.add(emitter);
                return emitter;
            }
        };

        AtomicReference<TaskStatus> dbHead = new AtomicReference<>(
                TaskStatus.of(TaskStatus.State.PROCESSING, "新运行进行中")
                        .withMeta(TaskStage.EXECUTOR_STARTED, "m-new", null, 5L));
        AtomicInteger throwNext = new AtomicInteger(0);
        service.subscribe(4L, TaskEventService.ANALYSIS, "核验", AnalysisMode.GENERAL, () -> {
            if (throwNext.get() > 0) {
                throwNext.decrementAndGet();
                throw new RuntimeException("transient db error");
            }
            return dbHead.get();
        });
        RecordingSseEmitter emitter = created.getFirst();
        assertEquals(1, emitter.events.size());

        // 1) 权威快照仍在 PROCESSING(m-new, seq=5)：一条过期的 null-seq FAILED 通知绝不能透传或关闭新运行流。
        service.publishAnalysis(4L, "核验", AnalysisMode.GENERAL,
                TaskStatus.of(TaskStatus.State.FAILED, "过期失败").withMeta(TaskStage.DEAD_LETTERED, "m-old", null, null),
                TaskStage.DEAD_LETTERED);
        assertEquals(1, emitter.events.size());
        assertEquals(0, emitter.completeCount.get());

        // 2) 快照读取短暂异常时，同样绝不回退透传未经校验的原始 FAILED 帧。
        throwNext.set(1);
        service.publishAnalysis(4L, "核验", AnalysisMode.GENERAL,
                TaskStatus.of(TaskStatus.State.FAILED, "未对账失败").withMeta(TaskStage.FAILED, "m-old", null, null),
                TaskStage.FAILED);
        assertEquals(1, emitter.events.size());
        assertEquals(0, emitter.completeCount.get());

        // 3) 仅当 DB 权威快照本身转为 COMPLETED 时才推送并关闭。
        dbHead.set(TaskStatus.completed("# 完成").withMeta(TaskStage.COMPLETED, "m-new", null, 6L));
        service.publishAnalysis(4L, "核验", AnalysisMode.GENERAL, dbHead.get(), TaskStage.COMPLETED);
        assertEquals(2, emitter.events.size());
        assertEquals(TaskStatus.State.COMPLETED, emitter.events.getLast().state());
        assertEquals(1, emitter.completeCount.get());
    }

    private static final class RecordingSseEmitter extends SseEmitter {
        final List<TaskEvent> events = new ArrayList<>();
        final AtomicInteger keepaliveCount = new AtomicInteger();
        final AtomicInteger completeCount = new AtomicInteger();

        @Override
        public void send(SseEventBuilder builder) {
            Set<ResponseBodyEmitter.DataWithMediaType> parts = builder.build();
            boolean foundEvent = false;
            for (ResponseBodyEmitter.DataWithMediaType part : parts) {
                if (part.getData() instanceof TaskEvent ev) {
                    events.add(ev);
                    foundEvent = true;
                }
            }
            if (!foundEvent) {
                keepaliveCount.incrementAndGet();
            }
        }

        @Override
        public void complete() {
            completeCount.incrementAndGet();
        }
    }
}
