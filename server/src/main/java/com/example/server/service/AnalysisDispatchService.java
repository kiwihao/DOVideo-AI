package com.example.server.service;

import com.example.server.common.ErrorCode;
import com.example.server.dto.AgentFeedback;
import com.example.server.dto.AgentState;
import com.example.server.dto.AnalysisMode;
import com.example.server.dto.AnalysisRunRecord;
import com.example.server.dto.AnalysisTaskMsg;
import com.example.server.dto.TaskStage;
import com.example.server.dto.TaskStatus;
import com.example.server.entity.MediaFile;
import com.example.server.exception.BusinessException;
import com.example.server.utils.AnalysisTaskKeys;
import com.example.server.utils.RedisCompareOps;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.redisson.api.RLock;
import org.redisson.api.RRateLimiter;
import org.redisson.api.RateIntervalUnit;
import org.redisson.api.RateType;
import org.redisson.api.RedissonClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

@Service
public class AnalysisDispatchService {

    private static final Logger log = LoggerFactory.getLogger(AnalysisDispatchService.class);
    private static final int USER_REQUESTS_PER_MINUTE = 5;
    private static final int GLOBAL_REQUESTS_PER_MINUTE = 30;
    private static final Duration ACTIVE_TTL = Duration.ofHours(6);
    private static final long DEFAULT_RECOVERY_DELAY_MS = Duration.ofSeconds(45).toMillis();
    private static final int DEFAULT_MAX_RECOVERIES = 3;

    private final AiService aiService;
    private final MediaService mediaService;
    private final StringRedisTemplate redisTemplate;
    private final RocketMQTemplate rocketMQTemplate;
    private final RedissonClient redissonClient;
    private final TaskEventService taskEventService;
    private final AgentCheckpointService checkpointService;
    private final FailedAnalysisTaskService failedTaskService;
    private final String analysisTopic;
    private final String deadLetterTopic;
    private final long recoveryDelayMs;
    private final int maxRecoveries;

    public AnalysisDispatchService(AiService aiService,
                                   MediaService mediaService,
                                   StringRedisTemplate redisTemplate,
                                   RocketMQTemplate rocketMQTemplate,
                                   RedissonClient redissonClient,
                                   TaskEventService taskEventService,
                                   String analysisTopic) {
        this(aiService, mediaService, redisTemplate, rocketMQTemplate, redissonClient,
                taskEventService, null, null, analysisTopic, "video-analysis-dlq",
                DEFAULT_RECOVERY_DELAY_MS, DEFAULT_MAX_RECOVERIES);
    }

    public AnalysisDispatchService(AiService aiService,
                                   MediaService mediaService,
                                   StringRedisTemplate redisTemplate,
                                   RocketMQTemplate rocketMQTemplate,
                                   RedissonClient redissonClient,
                                   TaskEventService taskEventService,
                                   AgentCheckpointService checkpointService,
                                   String analysisTopic,
                                   long recoveryDelayMs,
                                   int maxRecoveries) {
        this(aiService, mediaService, redisTemplate, rocketMQTemplate, redissonClient,
                taskEventService, checkpointService, null, analysisTopic, "video-analysis-dlq",
                recoveryDelayMs, maxRecoveries);
    }

    @Autowired
    public AnalysisDispatchService(AiService aiService,
                                   MediaService mediaService,
                                   StringRedisTemplate redisTemplate,
                                   RocketMQTemplate rocketMQTemplate,
                                   RedissonClient redissonClient,
                                   TaskEventService taskEventService,
                                   @Autowired(required = false) AgentCheckpointService checkpointService,
                                   @Autowired(required = false) FailedAnalysisTaskService failedTaskService,
                                   @Value("${rocketmq.topic.video-analysis:video-analysis-topic}")
                                   String analysisTopic,
                                   @Value("${rocketmq.topic.video-analysis-dlq:video-analysis-dlq}")
                                   String deadLetterTopic,
                                   @Value("${analysis.recovery.delay-ms:45000}")
                                   long recoveryDelayMs,
                                   @Value("${analysis.recovery.max-attempts:3}")
                                   int maxRecoveries) {
        this.aiService = aiService;
        this.mediaService = mediaService;
        this.redisTemplate = redisTemplate;
        this.rocketMQTemplate = rocketMQTemplate;
        this.redissonClient = redissonClient;
        this.taskEventService = taskEventService;
        this.checkpointService = checkpointService;
        this.failedTaskService = failedTaskService;
        this.analysisTopic = analysisTopic;
        this.deadLetterTopic = deadLetterTopic;
        this.recoveryDelayMs = Math.max(1_000L, recoveryDelayMs);
        this.maxRecoveries = Math.max(1, maxRecoveries);
    }

    /** 兼容旧调用方:未指定模式时按 GENERAL 提交。 */
    public SubmissionResult submit(MediaFile mediaFile, String goal, AgentFeedback revision) {
        return submit(mediaFile, goal, revision, AnalysisMode.GENERAL);
    }

    public SubmissionResult submit(MediaFile mediaFile, String goal, AgentFeedback revision, AnalysisMode mode) {
        AnalysisMode resolvedMode = mode == null ? AnalysisMode.GENERAL : mode;
        Long mediaId = mediaFile.getId();
        String action = revision == null
                ? AnalysisTaskMsg.START_ANALYSIS
                : AnalysisTaskMsg.REVISE_ANALYSIS;
        // START 与 REVISE 统一使用存储层归一化的媒体内容哈希，确保互斥与完成缓存键一致。
        String canonicalHash = contentHash(mediaId);
        String goalDigest = AnalysisTaskKeys.goalDigest(goal, resolvedMode);
        String activeKey = AnalysisTaskKeys.active(canonicalHash, goalDigest);
        String messageId = UUID.randomUUID().toString();
        String revisionId = revision == null ? null : UUID.randomUUID().toString();
        AnalysisTaskMsg msg = new AnalysisTaskMsg(
                mediaId, action, canonicalHash, goal, resolvedMode.name(), messageId, revisionId);

        if (!tryAcquireQuota(mediaFile.getUserId())) {
            return SubmissionResult.RATE_LIMITED;
        }

        AgentState.AgentPlan revisionPlan = null;
        if (revision != null && aiService != null) {
            revisionPlan = aiService.prepareRevisionPlan(revision, resolvedMode);
        }

        AnalysisRunRecord reservedRun = null;
        if (checkpointService != null) {
            AgentCheckpointService.ReserveResult reserve = checkpointService.reserve(
                    msg, revisionPlan, System.currentTimeMillis() + recoveryDelayMs);
            if (!reserve.accepted()) {
                return SubmissionResult.DUPLICATE;
            }
            reservedRun = reserve.run();
            setActiveBestEffort(activeKey, messageId);
        } else {
            Boolean accepted = redisTemplate.opsForValue().setIfAbsent(activeKey, messageId, ACTIVE_TTL);
            if (!Boolean.TRUE.equals(accepted)) return SubmissionResult.DUPLICATE;
            if (revision != null && aiService != null) aiService.stageRevision(revision, resolvedMode);
        }

        try {
            sendWithAmbiguousRetry(msg);
        } catch (IllegalArgumentException definiteRejection) {
            rollbackDefiniteRejection(msg, activeKey, mediaId, goal, resolvedMode, revision != null);
            log.error("analysis_dispatch_rejected mediaId={} userId={} errorType={}",
                    mediaId, mediaFile.getUserId(), definiteRejection.getClass().getSimpleName());
            return SubmissionResult.FAILED;
        } catch (RuntimeException ambiguousError) {
            // 只要任一次发送结果不确定（含首次不确定后二次重试抛出任何异常），绝不删除预留或回退旧终态，
            // 避免已被 Broker 接单的消息沦为孤儿；由有界恢复扫描使用同一 messageId 兜底重投。
            log.warn("analysis_dispatch_ambiguous mediaId={} messageId={} errorType={}",
                    mediaId, messageId, ambiguousError.getClass().getSimpleName());
            if (checkpointService == null) {
                RedisCompareOps.compareDelete(redisTemplate, activeKey, messageId);
                if (revision != null && aiService != null) aiService.cancelStagedRevision(mediaId, goal, resolvedMode);
                return SubmissionResult.FAILED;
            }
        }

        try {
            TaskStage queuedStage = revision == null ? TaskStage.QUEUED : TaskStage.REVISION_PENDING;
            String queuedText = revision == null ? "任务已进入异步分析队列" : "修订任务已进入异步分析队列";
            TaskStatus status = TaskStatus.of(TaskStatus.State.QUEUED, queuedText)
                    .withMeta(queuedStage, messageId, revisionId, reservedRun == null ? null : reservedRun.seq());
            taskEventService.publishAnalysis(mediaId, goal, resolvedMode, status, queuedStage);
        } catch (RuntimeException eventError) {
            // MQ 已经接单，通知失败不能把任务伪装成投递失败。
            log.warn("analysis_queued_event_failed mediaId={} userId={}",
                    mediaId, mediaFile.getUserId(), eventError);
        }
        return SubmissionResult.ACCEPTED;
    }

    private void sendWithAmbiguousRetry(AnalysisTaskMsg msg) {
        try {
            rocketMQTemplate.convertAndSend(analysisTopic, msg);
        } catch (IllegalArgumentException definiteFirstAttempt) {
            // 仅首次发送明确前置拒绝才允许视为确定未入队并触发回滚。
            throw definiteFirstAttempt;
        } catch (RuntimeException firstAmbiguous) {
            // 首次发送状态已不确定：重试一次同一 messageId；无论二次重试抛出何种异常，
            // 都必须保留不确定语义（包装为 AmbiguousDispatchException），绝不回滚预留。
            try {
                rocketMQTemplate.convertAndSend(analysisTopic, msg);
            } catch (RuntimeException secondError) {
                if (secondError != firstAmbiguous) {
                    secondError.addSuppressed(firstAmbiguous);
                }
                throw new AmbiguousDispatchException("二次同 ID 发送仍失败，保留预留等待恢复扫描", secondError);
            }
        }
    }

    private void setActiveBestEffort(String activeKey, String owner) {
        if (redisTemplate == null || activeKey == null || owner == null) return;
        try {
            redisTemplate.opsForValue().set(activeKey, owner, ACTIVE_TTL);
        } catch (RuntimeException e) {
            log.warn("analysis_active_key_set_ignored key={} errorType={}",
                    activeKey, e.getClass().getSimpleName());
        }
    }

    private void deleteActiveBestEffort(String activeKey, String owner) {
        if (redisTemplate == null || activeKey == null || owner == null) return;
        try {
            RedisCompareOps.compareDelete(redisTemplate, activeKey, owner);
        } catch (RuntimeException e) {
            log.warn("analysis_active_key_delete_ignored key={} errorType={}",
                    activeKey, e.getClass().getSimpleName());
        }
    }

    private static final class AmbiguousDispatchException extends IllegalStateException {
        private AmbiguousDispatchException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    private void rollbackDefiniteRejection(AnalysisTaskMsg msg,
                                           String activeKey,
                                           Long mediaId,
                                           String goal,
                                           AnalysisMode mode,
                                           boolean isRevision) {
        if (checkpointService != null) {
            boolean restored = checkpointService.rollbackUnclaimedReservation(msg);
            if (restored) {
                RedisCompareOps.compareDelete(redisTemplate, activeKey, msg.getMessageId());
            }
        } else {
            RedisCompareOps.compareDelete(redisTemplate, activeKey, msg.getMessageId());
            if (isRevision && aiService != null) aiService.cancelStagedRevision(mediaId, goal, mode);
        }
    }

    /**
     * 有界恢复：扫描到期未终结的运行头，检查分布式锁空闲且 DB 头未推进后，
     * 使用同一个 messageId 重新投递，兜底发送不确定窗口与 Broker 重试耗尽场景。
     */
    @Scheduled(fixedDelayString = "${analysis.recovery.scan-ms:30000}")
    public void scheduledRecoveryScan() {
        if (checkpointService == null) return;
        republishStaleRuns(System.currentTimeMillis());
    }

    public int republishStaleRuns(long nowEpochMs) {
        if (checkpointService == null) return 0;
        List<AgentCheckpointService.RecoverableRun> due = checkpointService.findDueRecoverableRuns(nowEpochMs);
        int republished = 0;
        for (AgentCheckpointService.RecoverableRun item : due) {
            AnalysisRunRecord run = item.run();
            AnalysisTaskMsg payload = run.dispatchPayload();
            if (payload == null) continue;

            // 1. 死信外发重试（已原子提交 DEAD_LETTERED 与失败台账，仅幂等补发 DLQ 主题）。
            if (run.phase() == AnalysisRunRecord.Phase.DEAD_LETTERED && run.isDlqPending()) {
                try {
                    rocketMQTemplate.convertAndSend(deadLetterTopic, payload);
                    checkpointService.markDlqDispatched(
                            item.mediaId(), item.runCheckpointKey(), run.messageId(), run.generation());
                    republished++;
                    log.info("analysis_dlq_outbox_republished mediaId={} messageId={}",
                            item.mediaId(), run.messageId());
                } catch (RuntimeException e) {
                    log.warn("analysis_dlq_outbox_republish_failed mediaId={} messageId={} errorType={}",
                            item.mediaId(), run.messageId(), e.getClass().getSimpleName());
                }
                continue;
            }

            AnalysisMode mode = AnalysisMode.fromNullable(payload.getMode());
            String goalDigest = AnalysisTaskKeys.goalDigest(payload.getUserGoal(), mode);
            String canonicalHash = AnalysisTaskKeys.normalizeContentHash(item.mediaId(), run.canonicalHash());
            String lockKey = AnalysisTaskKeys.lock(canonicalHash, goalDigest);
            if (redissonClient != null) {
                try {
                    RLock lock = redissonClient.getLock(lockKey);
                    if (lock != null && lock.isLocked()) continue;
                } catch (RuntimeException e) {
                    log.warn("analysis_recovery_lock_probe_ignored mediaId={} errorType={}",
                            item.mediaId(), e.getClass().getSimpleName());
                }
            }

            // 2. 无人值守恢复次数已耗尽：在行锁下原子转入可观测终态 FAILED 并落盘台账，避免任务永久卡死。
            if (run.recoveryCount() >= maxRecoveries) {
                AnalysisRunRecord exhausted = checkpointService.markRecoveryExhausted(
                        item.mediaId(),
                        item.runCheckpointKey(),
                        run.messageId(),
                        run.generation(),
                        maxRecoveries,
                        failedTaskService == null ? null : () -> failedTaskService.record(
                                payload,
                                Math.max(run.failures(), run.recoveryCount()),
                                new IllegalStateException("无人值守恢复重投达到上限(" + maxRecoveries + "次)")));
                if (exhausted != null) {
                    deleteActiveBestEffort(AnalysisTaskKeys.active(canonicalHash, goalDigest), run.messageId());
                    try {
                        if (taskEventService != null) {
                            taskEventService.publishAnalysis(
                                    item.mediaId(), payload.getUserGoal(), mode,
                                    TaskStatus.of(TaskStatus.State.FAILED, "任务派发恢复已达上限，请重新提交或由管理员重放")
                                            .withMeta(TaskStage.FAILED, exhausted.messageId(), exhausted.revisionId(), exhausted.seq()),
                                    TaskStage.FAILED);
                        }
                    } catch (RuntimeException ignored) {
                    }
                    log.warn("analysis_recovery_exhausted_marked_failed mediaId={} messageId={} recoveries={}",
                            item.mediaId(), exhausted.messageId(), exhausted.recoveryCount());
                }
                continue;
            }

            AnalysisTaskMsg toSend = checkpointService.claimRecoveryRedelivery(
                    item.mediaId(),
                    item.runCheckpointKey(),
                    run.messageId(),
                    run.generation(),
                    nowEpochMs,
                    nowEpochMs + recoveryDelayMs,
                    maxRecoveries);
            if (toSend == null) continue;
            // Redis 仅为热缓存优化，写入失败绝不能阻断 MQ 恢复投递。
            setActiveBestEffort(AnalysisTaskKeys.active(canonicalHash, goalDigest), toSend.getMessageId());
            try {
                rocketMQTemplate.convertAndSend(analysisTopic, toSend);
                republished++;
                log.info("analysis_recovery_republished mediaId={} messageId={} generation={}",
                        item.mediaId(), toSend.getMessageId(), run.generation());
            } catch (RuntimeException e) {
                log.warn("analysis_recovery_republish_failed mediaId={} messageId={} errorType={}",
                        item.mediaId(), toSend.getMessageId(), e.getClass().getSimpleName());
            }
        }
        return republished;
    }

    public boolean isActive(Long mediaId, String goal) {
        return isActive(mediaId, goal, AnalysisMode.GENERAL);
    }

    public boolean isActive(Long mediaId, String goal, AnalysisMode mode) {
        if (checkpointService != null) {
            AnalysisRunRecord run = checkpointService.loadRun(mediaId, goal, mode);
            if (run != null) return !run.isTerminal();
        }
        if (redisTemplate == null) return false;
        String goalDigest = AnalysisTaskKeys.goalDigest(goal, mode);
        return Boolean.TRUE.equals(redisTemplate.hasKey(
                AnalysisTaskKeys.active(contentHash(mediaId), goalDigest)))
                || Boolean.TRUE.equals(redisTemplate.hasKey(
                AnalysisTaskKeys.active("media-" + mediaId, goalDigest)));
    }

    /**
     * 追问和证据检索同样会触发模型调用，统一复用分析配额，避免绕过成本护栏。
     */
    public void requireAiQuota(Long userId) {
        try {
            if (!tryAcquireQuota(userId)) {
                throw new BusinessException(ErrorCode.RATE_LIMITED, "AI 请求过于频繁，请稍后再试");
            }
        } catch (BusinessException e) {
            throw e;
        } catch (RuntimeException e) {
            log.warn("ai_rate_limiter_unavailable userId={}", userId, e);
            throw new BusinessException(ErrorCode.SERVICE_UNAVAILABLE, "AI 服务限流器暂不可用，请稍后再试");
        }
    }

    private boolean tryAcquireQuota(Long userId) {
        if (redissonClient == null) return true;
        RRateLimiter userLimiter = redissonClient.getRateLimiter("limit:ai:user:" + userId);
        userLimiter.trySetRate(RateType.OVERALL, USER_REQUESTS_PER_MINUTE, 1, RateIntervalUnit.MINUTES);
        if (!userLimiter.tryAcquire()) return false;

        RRateLimiter globalLimiter = redissonClient.getRateLimiter("limit:ai:global");
        globalLimiter.trySetRate(
                RateType.OVERALL, GLOBAL_REQUESTS_PER_MINUTE, 1, RateIntervalUnit.MINUTES);
        return globalLimiter.tryAcquire();
    }

    private String contentHash(Long mediaId) {
        return AnalysisTaskKeys.normalizeContentHash(
                mediaId, mediaService.contentHash(mediaId));
    }

    public enum SubmissionResult {
        ACCEPTED,
        RATE_LIMITED,
        DUPLICATE,
        FAILED
    }
}
