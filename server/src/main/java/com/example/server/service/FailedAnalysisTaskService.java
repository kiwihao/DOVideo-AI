package com.example.server.service;

import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.example.server.dto.AnalysisMode;
import com.example.server.dto.AnalysisTaskMsg;
import com.example.server.dto.TaskStage;
import com.example.server.dto.TaskStatus;
import com.example.server.entity.FailedAnalysisTask;
import com.example.server.mapper.FailedAnalysisTaskMapper;
import com.example.server.utils.AnalysisTaskKeys;
import com.example.server.utils.RedisCompareOps;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;
import java.util.regex.Pattern;

@Service
public class FailedAnalysisTaskService {

    private static final Logger log = LoggerFactory.getLogger(FailedAnalysisTaskService.class);
    private static final Duration ACTIVE_TTL = Duration.ofHours(6);
    private static final long DEFAULT_RECOVERY_DELAY_MS = Duration.ofSeconds(45).toMillis();
    private static final String STATUS_FAILED = "FAILED";
    private static final String STATUS_REQUEUED = "REQUEUED";
    /** 毒消息可能连 mediaId 都没有，用哨兵值占位，保证台账可写、管理台可见。 */
    private static final long UNKNOWN_MEDIA_ID = -1L;
    private static final Pattern BEARER_SECRET = Pattern.compile(
            "(?i)(bearer\\s+)[A-Za-z0-9._~+/=-]{8,}");
    private static final Pattern NAMED_SECRET = Pattern.compile(
            "(?i)((?:api[-_ ]?key|token|secret)\\s*[=:]\\s*)[^\\s,;]{8,}");
    private static final Pattern PREFIXED_SECRET = Pattern.compile(
            "(?i)sk-[A-Za-z0-9_-]{16,}");

    private final FailedAnalysisTaskMapper taskMapper;
    private final RocketMQTemplate rocketMQTemplate;
    private final StringRedisTemplate redisTemplate;
    private final TaskEventService taskEventService;
    private final AgentCheckpointService checkpointService;
    private final MediaService mediaService;
    private final String analysisTopic;
    private final long recoveryDelayMs;

    public FailedAnalysisTaskService(FailedAnalysisTaskMapper taskMapper,
                                     RocketMQTemplate rocketMQTemplate,
                                     StringRedisTemplate redisTemplate,
                                     TaskEventService taskEventService,
                                     String analysisTopic) {
        this(taskMapper, rocketMQTemplate, redisTemplate, taskEventService, null, null,
                analysisTopic, DEFAULT_RECOVERY_DELAY_MS);
    }

    @Autowired
    public FailedAnalysisTaskService(FailedAnalysisTaskMapper taskMapper,
                                     RocketMQTemplate rocketMQTemplate,
                                     StringRedisTemplate redisTemplate,
                                     TaskEventService taskEventService,
                                     @Autowired(required = false) AgentCheckpointService checkpointService,
                                     @Autowired(required = false) MediaService mediaService,
                                     @Value("${rocketmq.topic.video-analysis:video-analysis-topic}")
                                     String analysisTopic,
                                     @Value("${analysis.recovery.delay-ms:45000}")
                                     long recoveryDelayMs) {
        this.taskMapper = taskMapper;
        this.rocketMQTemplate = rocketMQTemplate;
        this.redisTemplate = redisTemplate;
        this.taskEventService = taskEventService;
        this.checkpointService = checkpointService;
        this.mediaService = mediaService;
        this.analysisTopic = analysisTopic;
        this.recoveryDelayMs = Math.max(1_000L, recoveryDelayMs);
    }

    public Long record(AnalysisTaskMsg message, long attempts, Throwable error) {
        Throwable root = rootCause(error);
        FailedAnalysisTask task = new FailedAnalysisTask();
        task.setMediaId(message.getMediaId() == null ? UNKNOWN_MEDIA_ID : message.getMediaId());
        task.setAction(column(message.getAction(), "UNKNOWN", 32));
        task.setMode(AnalysisMode.fromNullable(message.getMode()).name());
        task.setContentHash(column(message.getContentHash(), "unknown", 128));
        task.setUserGoal(column(message.getUserGoal(), "(消息缺少分析目标)", 500));
        task.setAttemptCount((int) attempts);
        task.setErrorType(column(root.getClass().getSimpleName(), "UnknownError", 128));
        task.setErrorMessage(sanitizeError(root.getMessage()));
        task.setStatus(STATUS_FAILED);
        task.setCreatedAt(LocalDateTime.now());
        task.setUpdatedAt(LocalDateTime.now());
        taskMapper.insert(task);
        return task.getId();
    }

    private boolean isPlaceholderRecord(FailedAnalysisTask task) {
        return task.getMediaId() == null
                || task.getMediaId() == UNKNOWN_MEDIA_ID
                || !AnalysisTaskMsg.isSupportedAction(task.getAction());
    }

    private String column(String value, String fallback, int maxLength) {
        String text = value == null || value.isBlank() ? fallback : value;
        return text.length() <= maxLength ? text : text.substring(0, maxLength);
    }

    public List<FailedAnalysisTask> latest() {
        return taskMapper.selectList(new QueryWrapper<FailedAnalysisTask>()
                .orderByDesc("id")
                .last("LIMIT 100"));
    }

    public void replay(Long id) {
        FailedAnalysisTask task = taskMapper.selectById(id);
        if (task == null) throw new NoSuchElementException("失败任务不存在");
        if (!STATUS_FAILED.equals(task.getStatus())) {
            throw new IllegalArgumentException("该失败任务已经重放");
        }
        if (isPlaceholderRecord(task)) {
            throw new IllegalArgumentException("该记录来自非法任务消息，缺少可重放的原始参数");
        }

        AnalysisMode mode = AnalysisMode.fromNullable(task.getMode());
        String storedHash = mediaService != null ? mediaService.contentHash(task.getMediaId()) : null;
        String canonicalHash = AnalysisTaskKeys.normalizeContentHash(
                task.getMediaId(), storedHash != null && !storedHash.isBlank() ? storedHash : task.getContentHash());
        String goalDigest = AnalysisTaskKeys.goalDigest(task.getUserGoal(), mode);
        String activeKey = AnalysisTaskKeys.active(canonicalHash, goalDigest);
        String newMessageId = UUID.randomUUID().toString();

        AnalysisTaskMsg replayMsg;
        Long seq = null;
        AgentCheckpointService.ReplayReservation reserved = null;
        if (checkpointService != null) {
            reserved = checkpointService.reserveReplay(
                    id, task.getMediaId(), task.getAction(), task.getUserGoal(), mode,
                    canonicalHash, newMessageId, System.currentTimeMillis() + recoveryDelayMs);
            replayMsg = reserved.msg();
            seq = reserved.run().seq();
            if (redisTemplate != null) {
                try {
                    redisTemplate.opsForValue().set(activeKey, newMessageId, ACTIVE_TTL);
                } catch (RuntimeException ignored) {
                }
            }
        } else {
            Boolean accepted = redisTemplate.opsForValue().setIfAbsent(activeKey, newMessageId, ACTIVE_TTL);
            if (!Boolean.TRUE.equals(accepted)) throw new IllegalArgumentException("相同任务正在处理中");
            replayMsg = new AnalysisTaskMsg(
                    task.getMediaId(), task.getAction(), canonicalHash, task.getUserGoal(), mode.name(),
                    newMessageId, null);
        }

        boolean dispatched = false;
        try {
            if (redisTemplate != null) {
                try {
                    redisTemplate.delete(AnalysisTaskKeys.attempts(canonicalHash, goalDigest));
                } catch (RuntimeException ignored) {
                }
            }
            rocketMQTemplate.convertAndSend(analysisTopic, replayMsg);
            dispatched = true;
            task.setStatus(STATUS_REQUEUED);
            task.setUpdatedAt(LocalDateTime.now());
            if (taskMapper.updateById(task) != 1) {
                throw new IllegalStateException("失败任务重放台账更新失败");
            }
        } catch (IllegalArgumentException definite) {
            if (!dispatched) {
                if (checkpointService != null && reserved != null) {
                    checkpointService.rollbackUnclaimedReplay(replayMsg, reserved.rollback());
                }
                try {
                    RedisCompareOps.compareDelete(redisTemplate, activeKey, newMessageId);
                } catch (RuntimeException ignored) {
                }
            }
            throw definite;
        } catch (RuntimeException e) {
            if (!dispatched && checkpointService == null) {
                RedisCompareOps.compareDelete(redisTemplate, activeKey, newMessageId);
            } else {
                log.error("failed_analysis_replay_bookkeeping_failed taskId={} mediaId={}",
                        id, task.getMediaId(), e);
            }
            throw e;
        }

        try {
            TaskStatus status = TaskStatus.of(TaskStatus.State.QUEUED, "失败任务已由管理员重新入队")
                    .withMeta(TaskStage.MANUAL_REPLAY, replayMsg.getMessageId(), replayMsg.getRevisionId(), seq);
            taskEventService.publishAnalysis(task.getMediaId(), task.getUserGoal(), mode,
                    status, TaskStage.MANUAL_REPLAY);
        } catch (RuntimeException eventError) {
            log.warn("failed_analysis_replay_event_failed taskId={} mediaId={}",
                    id, task.getMediaId(), eventError);
        }
    }

    private Throwable rootCause(Throwable error) {
        Throwable current = error;
        while (current.getCause() != null && current.getCause() != current) {
            current = current.getCause();
        }
        return current;
    }

    private String truncate(String value, int maxLength) {
        if (value == null || value.length() <= maxLength) return value;
        return value.substring(0, maxLength);
    }

    private String sanitizeError(String value) {
        if (value == null) return null;
        String sanitized = BEARER_SECRET.matcher(value).replaceAll("$1****");
        sanitized = NAMED_SECRET.matcher(sanitized).replaceAll("$1****");
        sanitized = PREFIXED_SECRET.matcher(sanitized).replaceAll("****");
        return truncate(sanitized, 1_000);
    }
}
