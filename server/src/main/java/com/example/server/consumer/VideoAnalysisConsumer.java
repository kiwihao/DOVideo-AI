package com.example.server.consumer;

import com.example.server.dto.AgentState;
import com.example.server.dto.AnalysisMode;
import com.example.server.dto.AnalysisRunRecord;
import com.example.server.dto.AnalysisRunRecord.Phase;
import com.example.server.dto.AnalysisRunRecord.RunToken;
import com.example.server.dto.AnalysisTaskMsg;
import com.example.server.dto.TaskStage;
import com.example.server.dto.TaskStatus;
import com.example.server.service.AgentCheckpointService;
import com.example.server.service.AgentCheckpointService.ClaimKind;
import com.example.server.service.AgentCheckpointService.ClaimResult;
import com.example.server.service.AgentLoopService;
import com.example.server.service.AgentTelemetry;
import com.example.server.service.AiService;
import com.example.server.service.FailedAnalysisTaskService;
import com.example.server.service.MediaService;
import com.example.server.service.TaskEventService;
import com.example.server.utils.AnalysisTaskKeys;
import com.example.server.utils.RedisCompareOps;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.NoSuchElementException;
import java.util.concurrent.TimeUnit;

@Component
@RocketMQMessageListener(
        topic = "${rocketmq.topic.video-analysis:video-analysis-topic}",
        consumerGroup = "${rocketmq.consumer.group:video-analysis-group}",
        maxReconsumeTimes = 2)
public class VideoAnalysisConsumer implements RocketMQListener<AnalysisTaskMsg> {

    private static final Logger log = LoggerFactory.getLogger(VideoAnalysisConsumer.class);
    /** 应用级投递上限，需与注解上的 maxReconsumeTimes 保持一致。 */
    private static final int MAX_DELIVERY_ATTEMPTS = 3;
    private static final Duration ACTIVE_TTL = Duration.ofHours(6);
    private static final long DEFAULT_LOCK_WAIT_SECONDS = 35L;
    private static final long DEFAULT_RECOVERY_DELAY_MS = Duration.ofSeconds(45).toMillis();
    private static final int MAX_CAUSE_DEPTH = 16;

    private final AiService aiService;
    private final RedissonClient redissonClient;
    private final StringRedisTemplate redisTemplate;
    private final AgentCheckpointService checkpointService;
    private final RocketMQTemplate rocketMQTemplate;
    private final FailedAnalysisTaskService failedTaskService;
    private final MediaService mediaService;
    private final TaskEventService taskEventService;
    private final AgentTelemetry telemetry;
    private final String deadLetterTopic;
    private final long lockWaitSeconds;
    private final long recoveryDelayMs;

    public VideoAnalysisConsumer(AiService aiService,
                                 RedissonClient redissonClient,
                                 StringRedisTemplate redisTemplate,
                                 AgentCheckpointService checkpointService,
                                 RocketMQTemplate rocketMQTemplate,
                                 FailedAnalysisTaskService failedTaskService,
                                 MediaService mediaService,
                                 TaskEventService taskEventService,
                                 String deadLetterTopic) {
        this(aiService, redissonClient, redisTemplate, checkpointService, rocketMQTemplate,
                failedTaskService, mediaService, taskEventService, null,
                deadLetterTopic, DEFAULT_LOCK_WAIT_SECONDS, DEFAULT_RECOVERY_DELAY_MS);
    }

    @Autowired
    public VideoAnalysisConsumer(AiService aiService,
                                 RedissonClient redissonClient,
                                 StringRedisTemplate redisTemplate,
                                 AgentCheckpointService checkpointService,
                                 RocketMQTemplate rocketMQTemplate,
                                 FailedAnalysisTaskService failedTaskService,
                                 MediaService mediaService,
                                 TaskEventService taskEventService,
                                 @Autowired(required = false) AgentTelemetry telemetry,
                                 @Value("${rocketmq.topic.video-analysis-dead:video-analysis-dead-topic}")
                                 String deadLetterTopic,
                                 @Value("${analysis.consumer.lock-wait-seconds:35}")
                                 long lockWaitSeconds,
                                 @Value("${analysis.recovery.delay-ms:45000}")
                                 long recoveryDelayMs) {
        this.aiService = aiService;
        this.redissonClient = redissonClient;
        this.redisTemplate = redisTemplate;
        this.checkpointService = checkpointService;
        this.rocketMQTemplate = rocketMQTemplate;
        this.failedTaskService = failedTaskService;
        this.mediaService = mediaService;
        this.taskEventService = taskEventService;
        this.telemetry = telemetry;
        this.deadLetterTopic = deadLetterTopic;
        this.lockWaitSeconds = Math.max(1L, lockWaitSeconds);
        this.recoveryDelayMs = Math.max(1_000L, recoveryDelayMs);
    }

    @Override
    public void onMessage(AnalysisTaskMsg msg) {
        String rejection = rejectionReason(msg);
        if (rejection != null) {
            discardPoisonMessage(msg, rejection);
            return;
        }
        Long mediaId = msg.getMediaId();
        AnalysisMode mode = AnalysisMode.fromNullable(msg.getMode());
        String canonicalHash = AnalysisTaskKeys.normalizeContentHash(mediaId, msg.getContentHash());
        String goalDigest = AnalysisTaskKeys.goalDigest(msg.getUserGoal(), mode);
        String lockKey = AnalysisTaskKeys.lock(canonicalHash, goalDigest);
        String activeKey = AnalysisTaskKeys.active(canonicalHash, goalDigest);
        String completedKey = AnalysisTaskKeys.completed(canonicalHash, goalDigest);
        RLock lock = redissonClient.getLock(lockKey);

        // 等待超过看门狗租期、低于消费超时；持锁失败或被中断必须抛可重试异常，
        // 绝不静默 ACK 丢消息，也绝不计入业务失败次数或触发 DLQ/清理 activeKey。
        boolean acquired;
        try {
            acquired = lock.tryLock(lockWaitSeconds, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("video_analysis_lock_interrupted mediaId={} messageId={}", mediaId, msg.getMessageId());
            throw new LockContentionException("获取分析任务分布式锁被中断，等待消息队列重试", e);
        }
        if (!acquired) {
            log.warn("video_analysis_lock_busy mediaId={} messageId={} waitSeconds={}",
                    mediaId, msg.getMessageId(), lockWaitSeconds);
            throw new LockContentionException("分析任务锁正被占用，交由消息队列稍后重试");
        }

        boolean retrying = false;
        RunToken token = null;
        String activeOwner = msg.getMessageId();
        try {
            if (!mediaService.exists(mediaId)) {
                log.info("video_analysis_discarded_deleted_media mediaId={}", mediaId);
                return;
            }

            ClaimResult claim = checkpointService.claim(msg, System.currentTimeMillis() + recoveryDelayMs);
            if (claim.kind() == ClaimKind.DUPLICATE_COMPLETED || claim.kind() == ClaimKind.DUPLICATE_SUPERSEDED) {
                log.info("video_analysis_duplicate_acked mediaId={} messageId={} kind={}",
                        mediaId, msg.getMessageId(), claim.kind());
                return;
            }
            if (claim.kind() == ClaimKind.LEGACY_ORPHAN_QUARANTINED) {
                log.warn("video_analysis_legacy_orphan_quarantined mediaId={} action={} messageId={}",
                        mediaId, msg.getAction(), msg.getMessageId());
                return;
            }

            token = claim.token();
            // 使用 messageId:fence 作为活跃键归属值，避免同 messageId 的过期尝试在 finally 误删继任者活跃键。
            activeOwner = token.messageId() + ":" + token.fence();
            AnalysisRunRecord claimedRun = claim.run();
            if (redisTemplate != null) {
                try {
                    redisTemplate.opsForValue().set(activeKey, activeOwner, ACTIVE_TTL);
                } catch (RuntimeException ignored) {
                }
            }

            // 仅当当前未停在已保存草稿阶段时才发送 CONSUMING，避免恢复路径回退前端阶段展示。
            if (claimedRun.stage() == TaskStage.CONSUMING || claimedRun.stage() == TaskStage.REVISION_APPLIED) {
                publishSafely(mediaId, msg.getUserGoal(), mode,
                        TaskStatus.of(TaskStatus.State.PROCESSING, "视频分析任务开始执行")
                                .withMeta(claimedRun.stage(), token.messageId(), token.revisionId(), claimedRun.seq()),
                        claimedRun.stage());
            }

            // 先在 AiService 内部核对本地已提交结果与本地未审草稿（避免跨媒体缓存抢跑覆盖本地状态或跳过漂移校验）。
            AnalysisRunRecord finished = aiService.asyncAnalyze(token, msg);

            // finish() 已原子提交 COMPLETED；此后的存在性检查、读取与事件推送全部做后置异常隔离，
            // 严禁落入下方业务失败 catch 分支或触发重试/终态降级。
            try {
                if (!mediaService.exists(mediaId)) {
                    mediaService.purgeRuntimeArtifacts(mediaId);
                    log.info("video_analysis_cleanup_after_media_deleted mediaId={}", mediaId);
                    return;
                }
                AgentState completed = checkpointService.loadResultDb(mediaId, msg.getUserGoal(), mode);
                if (completed != null && completed.result() != null) {
                    publishSafely(mediaId, msg.getUserGoal(), mode,
                            TaskStatus.completed(completed).withMeta(
                                    finished.stage(), token.messageId(), token.revisionId(), finished.seq()),
                            TaskStage.COMPLETED);
                }
            } catch (RuntimeException postCommitError) {
                log.warn("video_analysis_post_commit_ignored mediaId={} messageId={} errorType={}",
                        mediaId, token.messageId(), postCommitError.getClass().getSimpleName());
            }
        } catch (AgentCheckpointService.StaleFenceException | AgentCheckpointService.CriticCasException e) {
            // 过期消费者被围栏拦截：不改写活跃态、不计入失败、不发 FAILED，直接 ACK 退出。
            activeOwner = null;
            log.warn("video_analysis_stale_fence_ignored mediaId={} messageId={} errorType={}",
                    mediaId, msg.getMessageId(), e.getClass().getSimpleName());
            return;
        } catch (AgentCheckpointService.ContextChangedException e) {
            String detail = "expected=" + e.expectedVersion() + " actual=" + e.actualVersion();
            AnalysisRunRecord terminal = recordTerminalOrNullIfStale(token, Phase.CONTEXT_CHANGED,
                    TaskStage.CONTEXT_CHANGED, "CONTEXT_CHANGED", detail, null);
            if (terminal == null) {
                activeOwner = null;
                return;
            }
            publishSafely(mediaId, msg.getUserGoal(), mode,
                    TaskStatus.of(TaskStatus.State.FAILED, "视频上下文已变化，已停止恢复草稿，请重新提交分析")
                            .withMeta(TaskStage.CONTEXT_CHANGED, token.messageId(), token.revisionId(), terminal.seq()),
                    TaskStage.CONTEXT_CHANGED);
            log.warn("video_analysis_context_changed mediaId={} messageId={}", mediaId, msg.getMessageId());
            return;
        } catch (AgentCheckpointService.UnverifiedDraftException e) {
            AnalysisRunRecord terminal = recordTerminalOrNullIfStale(token, Phase.UNVERIFIED_DRAFT,
                    TaskStage.UNVERIFIED_DRAFT, "UNVERIFIED_DRAFT", e.getClass().getSimpleName(), null);
            if (terminal == null) {
                activeOwner = null;
                return;
            }
            publishSafely(mediaId, msg.getUserGoal(), mode,
                    TaskStatus.of(TaskStatus.State.FAILED, "历史草稿缺少可校验元数据，请重新提交分析")
                            .withMeta(TaskStage.UNVERIFIED_DRAFT, token.messageId(), token.revisionId(), terminal.seq()),
                    TaskStage.UNVERIFIED_DRAFT);
            log.warn("video_analysis_unverified_draft mediaId={} messageId={}", mediaId, msg.getMessageId());
            return;
        } catch (AgentLoopService.BudgetExceededException e) {
            AnalysisRunRecord terminal = recordTerminalOrNullIfStale(token, Phase.BUDGET_EXHAUSTED,
                    TaskStage.BUDGET_EXHAUSTED, "BUDGET_EXHAUSTED", e.getClass().getSimpleName(), null);
            if (terminal == null) {
                activeOwner = null;
                return;
            }
            publishSafely(mediaId, msg.getUserGoal(), mode,
                    TaskStatus.of(TaskStatus.State.FAILED, e.getMessage())
                            .withMeta(TaskStage.BUDGET_EXHAUSTED, token.messageId(), token.revisionId(), terminal.seq()),
                    TaskStage.BUDGET_EXHAUSTED);
            log.warn("video_analysis_budget_exhausted mediaId={} messageId={} errorType={}",
                    mediaId, msg.getMessageId(), e.getClass().getSimpleName());
            return;
        } catch (Exception e) {
            boolean permanent = isPermanentFailure(e);
            AnalysisRunRecord failureState = null;
            int failures = 1;
            if (!permanent && token != null) {
                try {
                    failureState = checkpointService.recordTransientFailure(
                            token, MAX_DELIVERY_ATTEMPTS,
                            System.currentTimeMillis() + recoveryDelayMs,
                            currentTraceSnapshot());
                    failures = failureState.failures();
                } catch (AgentCheckpointService.StaleFenceException stale) {
                    activeOwner = null;
                    log.warn("video_analysis_stale_transient_ignored mediaId={} messageId={}",
                            mediaId, token.messageId());
                    return;
                }
            }
            if (!permanent && token != null && failures < MAX_DELIVERY_ATTEMPTS) {
                retrying = true;
                try {
                    RedisCompareOps.compareExpire(redisTemplate, activeKey, activeOwner, ACTIVE_TTL);
                } catch (RuntimeException ignored) {
                }
                publishSafely(mediaId, msg.getUserGoal(), mode,
                        TaskStatus.of(TaskStatus.State.PROCESSING, "本次执行失败，等待消息队列重试")
                                .withMeta(TaskStage.RETRYING, token.messageId(), token.revisionId(), failureState.seq()),
                        TaskStage.RETRYING);
                log.warn("video_analysis_retry_scheduled mediaId={} messageId={} failures={} errorType={}",
                        mediaId, token.messageId(), failures, e.getClass().getSimpleName());
                throw new IllegalStateException("视频分析消费失败，交由 RocketMQ 重试");
            }
            if (token != null && (permanent || failures >= MAX_DELIVERY_ATTEMPTS)) {
                int finalFailures = failures;
                AnalysisRunRecord terminal;
                try {
                    // 先在运行头行锁与围栏校验下原子落盘失败台账与 DEAD_LETTERED(dlqPending=true)，
                    // 若已失锁直接抛 StaleFenceException 退出，绝不写脏台账、发假死信或删继任活跃键。
                    terminal = checkpointService.recordDeadLetterTerminal(
                            token,
                            msg,
                            e.getClass().getSimpleName(),
                            System.currentTimeMillis() + recoveryDelayMs,
                            () -> failedTaskService.record(msg, finalFailures, e),
                            currentTraceSnapshot());
                } catch (AgentCheckpointService.StaleFenceException stale) {
                    activeOwner = null;
                    log.warn("video_analysis_stale_dlq_ignored mediaId={} messageId={}",
                            mediaId, token.messageId());
                    return;
                }
                // 终态与台账已原子提交：幂等外发死信主题；若 Broker 短暂抖动，保留 dlqPending=true 由定时恢复安全补发，
                // 绝不重复插入台账或重跑昂贵模型。
                try {
                    rocketMQTemplate.convertAndSend(deadLetterTopic, msg);
                    checkpointService.markDlqDispatched(
                            mediaId, "run:" + goalDigest, token.messageId(), token.generation());
                } catch (RuntimeException deadLetterError) {
                    log.error("video_analysis_dead_letter_outbox_pending mediaId={} messageId={} errorType={}",
                            mediaId, token.messageId(), deadLetterError.getClass().getSimpleName());
                }
                publishSafely(mediaId, msg.getUserGoal(), mode,
                        TaskStatus.of(TaskStatus.State.FAILED, "分析失败，已进入人工处理队列")
                                .withMeta(TaskStage.DEAD_LETTERED, token.messageId(), token.revisionId(), terminal.seq()),
                        TaskStage.DEAD_LETTERED);
                log.error("video_analysis_dead_lettered mediaId={} messageId={} attempts={} permanent={} errorType={}",
                        mediaId, token.messageId(), failures, permanent, e.getClass().getSimpleName());
                return;
            }
            log.error("video_analysis_consume_failed mediaId={} errorType={}", mediaId, e.getClass().getSimpleName());
            throw new IllegalStateException("视频分析消费失败");
        } finally {
            if (!retrying && activeOwner != null) {
                try {
                    RedisCompareOps.compareDelete(redisTemplate, activeKey, activeOwner);
                } catch (RuntimeException ignored) {
                }
            }
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    private AnalysisRunRecord recordTerminalOrNullIfStale(RunToken token,
                                                          Phase phase,
                                                          TaskStage stage,
                                                          String errorCode,
                                                          String errorDetail,
                                                          Long ledgerId) {
        if (token == null) return null;
        try {
            return checkpointService.recordTerminalFailure(
                    token, phase, stage, errorCode, errorDetail, ledgerId, currentTraceSnapshot());
        } catch (AgentCheckpointService.StaleFenceException e) {
            log.warn("terminal_failure_fenced_out mediaId={} messageId={}", token.mediaId(), token.messageId());
            return null;
        }
    }

    private java.util.Map<String, Object> currentTraceSnapshot() {
        return telemetry == null ? null : telemetry.snapshotCurrent();
    }

    private void publishSafely(Long mediaId, String goal, AnalysisMode mode, TaskStatus status, TaskStage stage) {
        try {
            taskEventService.publishAnalysis(mediaId, goal, mode, status, stage);
        } catch (RuntimeException e) {
            // 通知与缓存异常绝不能把已提交的成功或终态结果降级成失败。
            log.warn("task_event_publish_ignored mediaId={} stage={} errorType={}",
                    mediaId, stage, e.getClass().getSimpleName());
        }
    }

    private String rejectionReason(AnalysisTaskMsg msg) {
        if (msg == null) return "消息体为空";
        if (msg.getMediaId() == null) return "缺少 mediaId";
        if (msg.getUserGoal() == null || msg.getUserGoal().isBlank()) return "缺少分析目标";
        if (!msg.hasSupportedAction()) return "不支持的 action=" + msg.getAction();
        return null;
    }

    private void discardPoisonMessage(AnalysisTaskMsg msg, String reason) {
        log.error("video_analysis_poison_message reason={} payload={}", reason, describe(msg));
        if (msg == null) return;

        IllegalArgumentException error =
                new IllegalArgumentException("invalid video analysis message: " + reason);
        boolean recorded = false;
        boolean deadLettered = false;
        try {
            failedTaskService.record(msg, 0, error);
            recorded = true;
        } catch (RuntimeException recordError) {
            log.error("poison_message_record_failed payload={}", describe(msg), recordError);
        }
        try {
            rocketMQTemplate.convertAndSend(deadLetterTopic, msg);
            deadLettered = true;
        } catch (RuntimeException dispatchError) {
            log.error("poison_message_dead_letter_failed payload={}", describe(msg), dispatchError);
        }

        if (!recorded && !deadLettered) {
            throw new IllegalStateException(
                    "毒消息无法收敛：失败台账与失败主题均不可用，拒绝确认以避免消息丢失", error);
        }
        releasePoisonTaskState(msg);
    }

    private void releasePoisonTaskState(AnalysisTaskMsg msg) {
        if (msg.getMediaId() == null || msg.getUserGoal() == null || msg.getUserGoal().isBlank()) {
            return;
        }
        try {
            AnalysisMode mode = AnalysisMode.fromNullable(msg.getMode());
            String contentHash = AnalysisTaskKeys.normalizeContentHash(
                    msg.getMediaId(), msg.getContentHash());
            String goalDigest = AnalysisTaskKeys.goalDigest(msg.getUserGoal(), mode);
            if (msg.hasMessageId()) {
                RedisCompareOps.compareDelete(redisTemplate,
                        AnalysisTaskKeys.active(contentHash, goalDigest), msg.getMessageId());
            } else if (redisTemplate != null) {
                redisTemplate.delete(AnalysisTaskKeys.active(contentHash, goalDigest));
            }
            saveStage(msg.getMediaId(), msg.getUserGoal(), mode, TaskStage.DEAD_LETTERED);
            publishSafely(msg.getMediaId(), msg.getUserGoal(), mode,
                    TaskStatus.of(TaskStatus.State.FAILED, "任务消息非法，已终止"),
                    TaskStage.DEAD_LETTERED);
        } catch (RuntimeException e) {
            log.warn("poison_message_state_release_failed payload={}", describe(msg), e);
        }
    }

    private String describe(AnalysisTaskMsg msg) {
        if (msg == null) return "null";
        return "mediaId=" + msg.getMediaId()
                + " action=" + msg.getAction()
                + " messageId=" + msg.getMessageId()
                + " contentHash=" + msg.getContentHash()
                + " goalLength=" + (msg.getUserGoal() == null ? 0 : msg.getUserGoal().length());
    }

    private boolean isPermanentFailure(Throwable error) {
        Throwable current = error;
        for (int depth = 0; current != null && depth < MAX_CAUSE_DEPTH; depth++) {
            if (current instanceof IllegalArgumentException
                    || current instanceof SecurityException
                    || current instanceof NoSuchElementException) {
                return true;
            }
            if (current.getCause() == current) break;
            current = current.getCause();
        }
        return false;
    }

    private Long parseMediaId(String value, String completedKey) {
        try {
            return Long.valueOf(value);
        } catch (NumberFormatException e) {
            if (redisTemplate != null) redisTemplate.delete(completedKey);
            log.warn("invalid_completed_media_reference key={} value={}", completedKey, value);
            return null;
        }
    }

    private void saveStage(Long mediaId, String goal, AnalysisMode mode, TaskStage stage) {
        try {
            checkpointService.saveStage(mediaId, goal, mode, stage);
        } catch (RuntimeException e) {
            log.warn("analysis_stage_checkpoint_failed mediaId={} stage={}", mediaId, stage, e);
        }
    }

    /** 分布式锁争用/中断导致的受控可重试异常，绝不计入业务失败次数或触发死信。 */
    public static class LockContentionException extends IllegalStateException {
        public LockContentionException(String message) {
            super(message);
        }

        public LockContentionException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
