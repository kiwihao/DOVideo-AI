package com.example.server.restart;

import com.example.server.consumer.VideoAnalysisConsumer;
import com.example.server.dto.AgentState;
import com.example.server.dto.AnalysisMode;
import com.example.server.dto.AnalysisRunRecord;
import com.example.server.dto.AnalysisTaskMsg;
import com.example.server.dto.TaskStage;
import com.example.server.dto.TaskStatus;
import com.example.server.mapper.MediaFileMapper;
import com.example.server.repository.AgentCheckpointRepository;
import com.example.server.service.AgentCheckpointService;
import com.example.server.service.AgentLoopService;
import com.example.server.service.AgentTelemetry;
import com.example.server.service.AiService;
import com.example.server.service.EvidenceVerificationService;
import com.example.server.service.FailedAnalysisTaskService;
import com.example.server.service.LongVideoContextService;
import com.example.server.service.MediaService;
import com.example.server.service.TaskEventService;
import com.example.server.service.mode.ModeRegistry;
import com.example.server.utils.DeepSeekUtils;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * 隔离重启验证子进程入口：运行完整的生产 VideoAnalysisConsumer → AiService → AgentLoopService
 * → AgentCheckpointService → DeepSeekUtils 链路，使用文件持久化模拟跨进程数据库，内存与缓存完全独立。
 */
public final class IsolatedConsumerWorkerMain {

    public static final int CRASH_EXIT_CODE = 137;

    public static void main(String[] args) throws Exception {
        Path storeDir = Path.of(arg(args, "--store"));
        String modelUrl = arg(args, "--model-url");
        Path msgFile = Path.of(arg(args, "--msg-file"));
        String haltMode = arg(args, "--halt-mode");
        Path pidFile = Path.of(arg(args, "--pid-file"));

        long pid = ProcessHandle.current().pid();
        Files.writeString(pidFile, String.valueOf(pid));

        FileBackedStore store = new FileBackedStore(storeDir);
        ObjectMapper mapper = store.mapper();
        AnalysisTaskMsg msg = mapper.readValue(msgFile.toFile(), AnalysisTaskMsg.class);

        AgentCheckpointRepository repository = new AgentCheckpointRepository(null, mapper, store.checkpointMapper());
        AgentCheckpointService checkpointService = new AgentCheckpointService(null, mapper, repository) {
            @Override
            public AnalysisRunRecord saveExecutionState(AnalysisRunRecord.RunToken token,
                                                        AgentState draft,
                                                        Map<String, Object> traceSnapshot) {
                AnalysisRunRecord saved = super.saveExecutionState(token, draft, traceSnapshot);
                if ("AFTER_EXECUTOR_COMMIT".equals(haltMode)) {
                    // 草稿已原子落盘、尚未进入 Critic 时硬中断当前 JVM（不执行任何 finally 或内存清理）。
                    store.appendEvent(new FileBackedStore.RecordedEvent(
                            pid, Instant.now().toString(), "CRASH_BARRIER",
                            TaskStage.EXECUTOR_COMPLETED.name(), token.messageId(), token.revisionId(),
                            saved.seq(), "hard_halt_after_executor_commit"));
                    Runtime.getRuntime().halt(CRASH_EXIT_CODE);
                }
                return saved;
            }
        };

        AgentTelemetry telemetry = new AgentTelemetry(null, mapper, checkpointService);
        ThreadPoolTaskExecutor modelPool = new ThreadPoolTaskExecutor();
        modelPool.setCorePoolSize(2);
        modelPool.setMaxPoolSize(2);
        modelPool.setQueueCapacity(16);
        modelPool.initialize();

        try {
            DeepSeekUtils deepSeek = new DeepSeekUtils(
                    "test-local-key",
                    modelUrl,
                    "scripted-local-model",
                    15L,
                    0D,
                    0D,
                    0D,
                    telemetry,
                    mapper,
                    modelPool);

            TaskEventService eventService = new TaskEventService(null, mapper) {
                @Override
                public void publishAnalysis(Long mediaId, String goal, AnalysisMode mode,
                                            TaskStatus status, TaskStage stage) {
                    store.appendEvent(new FileBackedStore.RecordedEvent(
                            pid,
                            Instant.now().toString(),
                            status == null || status.state() == null ? "" : status.state().name(),
                            stage == null ? (status == null || status.stage() == null ? "" : status.stage().name()) : stage.name(),
                            status == null ? null : status.messageId(),
                            status == null ? null : status.revisionId(),
                            status == null ? null : status.seq(),
                            status == null ? null : status.message()));
                }
            };

            LongVideoContextService longVideoContextService = new LongVideoContextService(telemetry, null, null, null);
            AgentLoopService loopService = new AgentLoopService(
                    deepSeek, longVideoContextService, checkpointService, telemetry,
                    new EvidenceVerificationService(), eventService,
                    2, 120_000L, 50_000L, 0D);

            MediaFileMapper mediaMapper = store.mediaMapper();
            MediaService mediaService = mock(MediaService.class);
            when(mediaService.exists(anyLong())).thenAnswer(inv -> store.selectMedia(inv.getArgument(0)) != null);
            when(mediaService.contentHash(anyLong())).thenAnswer(inv -> {
                var m = store.selectMedia(inv.getArgument(0));
                return m == null ? null : m.getContentHash();
            });

            RedissonClient redisson = mock(RedissonClient.class);
            RLock lock = mock(RLock.class);
            when(redisson.getLock(anyString())).thenReturn(lock);
            when(lock.tryLock(anyLong(), any(TimeUnit.class))).thenReturn(true);
            when(lock.isHeldByCurrentThread()).thenReturn(true);

            RocketMQTemplate mq = mock(RocketMQTemplate.class);
            doAnswer(inv -> {
                store.recordDlqSend(inv.getArgument(0), inv.getArgument(1));
                return null;
            }).when(mq).convertAndSend(anyString(), any(Object.class));
            FailedAnalysisTaskService failedTaskService = new FailedAnalysisTaskService(
                    store.failedTaskMapper(), mq, null, eventService, checkpointService,
                    mediaService, "video-analysis-topic", 1_000L);

            AiService aiService = new AiService(
                    mediaMapper, null, longVideoContextService, loopService, checkpointService,
                    telemetry, mediaService, eventService, redisson, null, new ModeRegistry());

            VideoAnalysisConsumer consumer = new VideoAnalysisConsumer(
                    aiService, redisson, null, checkpointService, mq, failedTaskService,
                    mediaService, eventService, telemetry, "video-analysis-dead-topic", 2L, 1_000L);

            consumer.onMessage(msg);
        } finally {
            modelPool.shutdown();
        }
    }

    private static String arg(String[] args, String flag) {
        for (int i = 0; i < args.length - 1; i++) {
            if (flag.equals(args[i])) return args[i + 1];
        }
        throw new IllegalArgumentException("Missing flag: " + flag);
    }
}
