package com.example.server.service;

import com.example.server.dto.AgentFeedback;
import com.example.server.dto.AgentState;
import com.example.server.dto.AnalysisMode;
import com.example.server.dto.AnalysisRunRecord;
import com.example.server.dto.AnalysisRunRecord.RunToken;
import com.example.server.dto.AnalysisTaskMsg;
import com.example.server.dto.TaskStage;
import com.example.server.dto.TaskStatus;
import com.example.server.dto.VideoContext;
import com.example.server.dto.VideoEvidenceHit;
import com.example.server.entity.MediaFile;
import com.example.server.mapper.MediaFileMapper;
import com.example.server.service.mode.ModeRegistry;
import com.example.server.utils.AnalysisTaskKeys;
import com.example.server.utils.RedisCompareOps;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/** 视频分析的应用层入口，负责串起上下文构建、AgentLoop 和结果落库。 */
@Service
public class AiService {

    private static final Logger log = LoggerFactory.getLogger(AiService.class);
    /**
     * 等待同一视频上下文构建完成的窗口。ASR + 关键帧 OCR 是分钟级作业，取 5 分钟可以覆盖
     * 绝大多数并发争用；超出后不再本地死等，改由 RocketMQ 重投（见 resolveContext）。
     */
    private static final long CONTEXT_LOCK_WAIT_SECONDS = 300;
    /** 内容级归属索引的有效期，与结果复用键保持同一量级。 */
    private static final Duration CONTEXT_OWNER_TTL = Duration.ofDays(7);
    private static final Duration COMPLETED_TTL = Duration.ofDays(7);

    private final MediaFileMapper mediaFileMapper;
    private final VideoContextService videoContextService;
    private final LongVideoContextService longVideoContextService;
    private final AgentLoopService agentLoopService;
    private final AgentCheckpointService checkpointService;
    private final AgentTelemetry telemetry;
    private final MediaService mediaService;
    private final TaskEventService taskEventService;
    private final RedissonClient redissonClient;
    private final StringRedisTemplate redisTemplate;
    private final ModeRegistry modeRegistry;

    public AiService(MediaFileMapper mediaFileMapper,
                     VideoContextService videoContextService,
                     LongVideoContextService longVideoContextService,
                     AgentLoopService agentLoopService,
                     AgentCheckpointService checkpointService,
                     AgentTelemetry telemetry,
                     MediaService mediaService,
                     TaskEventService taskEventService,
                     RedissonClient redissonClient,
                     StringRedisTemplate redisTemplate,
                     ModeRegistry modeRegistry) {
        this.mediaFileMapper = mediaFileMapper;
        this.videoContextService = videoContextService;
        this.longVideoContextService = longVideoContextService;
        this.agentLoopService = agentLoopService;
        this.checkpointService = checkpointService;
        this.telemetry = telemetry;
        this.mediaService = mediaService;
        this.taskEventService = taskEventService;
        this.redissonClient = redissonClient;
        this.redisTemplate = redisTemplate;
        this.modeRegistry = modeRegistry;
    }

    /** 兼容旧调用方:未指定模式时按 GENERAL 分析。 */
    public void asyncAnalyze(Long mediaId, String userGoal) {
        asyncAnalyze(mediaId, userGoal, AnalysisMode.GENERAL);
    }

    public void asyncAnalyze(Long mediaId, String userGoal, AnalysisMode mode) {
        AnalysisMode resolvedMode = mode == null ? AnalysisMode.GENERAL : mode;
        MediaFile mediaFile = mediaFileMapper.selectById(mediaId);
        if (mediaFile == null) throw new IllegalArgumentException("media does not exist: " + mediaId);
        String traceId = telemetry.start(mediaId, userGoal, resolvedMode);
        telemetry.bind(traceId);
        TaskStage currentStage = TaskStage.VIDEO_CONTEXT;

        try {
            AgentState agentState = checkpointService.loadResult(mediaId, userGoal, resolvedMode);
            if (agentState != null && agentState.result() != null) {
                persistResult(mediaFile, agentState);
                telemetry.increment(traceId, "checkpointHits", 1);
                return;
            }

            VideoContext videoContext = resolveContext(mediaFile, userGoal, traceId, resolvedMode, false);
            mediaFile.setTranscriptText(videoContext.transcriptText());
            currentStage = TaskStage.AGENT_LOOP;
            taskEventService.publishAnalysis(mediaId, userGoal, resolvedMode,
                    TaskStatus.of(TaskStatus.State.PROCESSING, "多模态上下文已就绪，Agent 开始分析"),
                    TaskStage.AGENT_LOOP);
            long agentStarted = System.nanoTime();
            try {
                agentState = agentLoopService.run(mediaId, videoContext, modeRegistry.of(resolvedMode));
                telemetry.stage(traceId, TaskStage.AGENT_LOOP.name(), agentStarted, true);
            } catch (RuntimeException e) {
                telemetry.stage(traceId, TaskStage.AGENT_LOOP.name(), agentStarted, false);
                throw e;
            }
            persistResult(mediaFile, agentState);
            log.info("agent_analysis_completed traceId={} mediaId={} rounds={}",
                    traceId, mediaId, agentState.round());
        } catch (Exception e) {
            try {
                checkpointService.saveFailure(mediaId, userGoal, resolvedMode, currentStage, e);
            } catch (RuntimeException checkpointError) {
                e.addSuppressed(checkpointError);
                log.error("agent_failure_checkpoint_write_failed traceId={} mediaId={} errorType={}",
                        traceId, mediaId, checkpointError.getClass().getSimpleName());
            }
            log.error("agent_analysis_failed traceId={} mediaId={} stage={} errorType={}",
                    traceId, mediaId, currentStage, e.getClass().getSimpleName());
            if (e instanceof AgentLoopService.BudgetExceededException budgetExceeded) {
                throw budgetExceeded;
            }
            throw new IllegalStateException("AI analysis failed", e);
        } finally {
            telemetry.flush(traceId);
            telemetry.clear();
        }
    }

    /**
     * P1-1 围栏执行入口：在消费者完成 DB claim 后调用。
     * 先恢复持久化 Trace，再从 DB 真源校验/加载上下文并进入 AgentLoop，最后通过单一事务 finalizer
     * 原子提交最终结果、媒体摘要、运行头终态与修订清理。
     */
    public AnalysisRunRecord asyncAnalyze(RunToken token, AnalysisTaskMsg msg) {
        Long mediaId = token.mediaId();
        String userGoal = token.goal();
        AnalysisMode resolvedMode = token.mode();
        MediaFile mediaFile = mediaFileMapper.selectById(mediaId);
        if (mediaFile == null) throw new IllegalArgumentException("media does not exist: " + mediaId);

        String traceId = telemetry.openOrResume(token);
        telemetry.bind(traceId);
        TaskStage currentStage = TaskStage.VIDEO_CONTEXT;

        try {
            // 1. 优先从 MySQL 真源原子加载本任务恢复快照：先本地结果、再本地在途草稿，最后才考虑跨媒体复用。
            AgentCheckpointService.ResumeSnapshot resume = checkpointService.loadForResume(token);
            if (!msg.isRevision()) {
                AgentState existing = resume.result();
                if (existing != null && existing.result() != null) {
                    telemetry.increment(traceId, "checkpointHits", 1);
                    telemetry.markAttemptFinished("COMPLETED");
                    return checkpointService.finish(
                            token,
                            existing,
                            telemetry.snapshotCurrent(),
                            state -> persistResultInTx(mediaFile, state),
                            () -> afterCommittedFinish(mediaFile, token, msg, existing));
                }
            }

            // 2. 若已存在本地草稿：必须在重建/复用上下文之前检查 DB 真源上下文，
            //    缺失时立即拒绝为 CONTEXT_CHANGED（零 ASR/零模型调用/绝不静默重建）。
            AgentState savedDraft = resume.criticState();
            VideoContext videoContext;
            if (savedDraft != null && savedDraft.result() != null) {
                VideoContext dbContext = resume.context();
                if (dbContext == null) {
                    String expectedVersion = savedDraft.meta() == null ? "UNKNOWN" : savedDraft.meta().contextVersion();
                    telemetry.recordRejection(token, TaskStage.CONTEXT_CHANGED, "CONTEXT_CHANGED",
                            savedDraft.round(),
                            savedDraft.meta() == null ? null : savedDraft.meta().draftVersion(),
                            "expected=" + expectedVersion + " actual=ABSENT");
                    throw new AgentCheckpointService.ContextChangedException(expectedVersion, "ABSENT");
                }
                telemetry.increment(traceId, "contextCheckpointHits", 1);
                videoContext = new VideoContext(dbContext.source(), userGoal, dbContext.segments());
            } else {
                // 3. 仅对无本地结果且无本地草稿的非修订 START，尝试经严格溯源校验的跨媒体复用。
                if (!msg.isRevision()) {
                    AnalysisRunRecord reused = tryReuseSharedCompleted(token, mediaFile, msg);
                    if (reused != null) {
                        telemetry.increment(traceId, "checkpointHits", 1);
                        telemetry.markAttemptFinished("COMPLETED");
                        telemetry.flushCurrent(token, reused.stage());
                        return reused;
                    }
                }
                videoContext = resolveContext(mediaFile, userGoal, traceId, resolvedMode, true);
            }

            mediaFile.setTranscriptText(videoContext.transcriptText());
            currentStage = TaskStage.AGENT_LOOP;
            long agentStarted = System.nanoTime();
            AgentState agentState;
            try {
                agentState = agentLoopService.runWithToken(token, videoContext, modeRegistry.of(resolvedMode));
                telemetry.stage(traceId, TaskStage.AGENT_LOOP.name(), agentStarted, true);
            } catch (RuntimeException e) {
                telemetry.stage(traceId, TaskStage.AGENT_LOOP.name(), agentStarted, false);
                throw e;
            }
            telemetry.markAttemptFinished("COMPLETED");
            AnalysisRunRecord finished = checkpointService.finish(
                    token,
                    agentState,
                    telemetry.snapshotCurrent(),
                    state -> persistResultInTx(mediaFile, state),
                    () -> afterCommittedFinish(mediaFile, token, msg, agentState));
            log.info("agent_analysis_completed traceId={} mediaId={} messageId={} rounds={}",
                    traceId, mediaId, token.messageId(), agentState.round());
            return finished;
        } catch (AgentCheckpointService.StaleFenceException
                 | AgentCheckpointService.CriticCasException e) {
            telemetry.markAttemptFinished("FENCED_OUT");
            log.warn("agent_analysis_fenced_out traceId={} mediaId={} messageId={} errorType={}",
                    traceId, mediaId, token.messageId(), e.getClass().getSimpleName());
            throw e;
        } catch (AgentCheckpointService.ContextChangedException e) {
            telemetry.markAttemptFinished("FAILED");
            flushTraceBestEffort(token, TaskStage.CONTEXT_CHANGED);
            log.warn("agent_analysis_stopped traceId={} mediaId={} messageId={} stage={} errorType={}",
                    traceId, mediaId, token.messageId(), currentStage, e.getClass().getSimpleName());
            throw e;
        } catch (AgentCheckpointService.UnverifiedDraftException e) {
            telemetry.markAttemptFinished("FAILED");
            flushTraceBestEffort(token, TaskStage.UNVERIFIED_DRAFT);
            log.warn("agent_analysis_stopped traceId={} mediaId={} messageId={} stage={} errorType={}",
                    traceId, mediaId, token.messageId(), currentStage, e.getClass().getSimpleName());
            throw e;
        } catch (AgentLoopService.BudgetExceededException e) {
            telemetry.markAttemptFinished("FAILED");
            flushTraceBestEffort(token, TaskStage.BUDGET_EXHAUSTED);
            log.warn("agent_analysis_stopped traceId={} mediaId={} messageId={} stage={} errorType={}",
                    traceId, mediaId, token.messageId(), currentStage, e.getClass().getSimpleName());
            throw e;
        } catch (Exception e) {
            telemetry.markAttemptFinished("FAILED");
            flushTraceBestEffort(token, currentStage);
            log.error("agent_analysis_failed traceId={} mediaId={} messageId={} stage={} errorType={}",
                    traceId, mediaId, token.messageId(), currentStage, e.getClass().getSimpleName());
            throw new IllegalStateException("AI analysis failed", e);
        } finally {
            telemetry.flush(traceId);
            telemetry.clear();
        }
    }

    private AnalysisRunRecord tryReuseSharedCompleted(RunToken token, MediaFile targetMedia, AnalysisTaskMsg msg) {
        if (redisTemplate == null || msg.isRevision()) return null;
        String canonicalHash = resolveCanonicalHash(targetMedia.getId(), msg.getContentHash());
        String completedKey = AnalysisTaskKeys.completed(canonicalHash, token.goalDigest());
        String completedMediaId;
        try {
            completedMediaId = redisTemplate.opsForValue().get(completedKey);
        } catch (RuntimeException e) {
            return null;
        }
        if (completedMediaId == null || completedMediaId.isBlank()) return null;
        Long sourceMediaId;
        try {
            sourceMediaId = Long.parseLong(completedMediaId);
        } catch (NumberFormatException e) {
            RedisCompareOps.compareDelete(redisTemplate, completedKey, completedMediaId);
            return null;
        }
        if (sourceMediaId.equals(targetMedia.getId())) return null;
        AnalysisRunRecord reused = reuseResultFenced(token, sourceMediaId, msg);
        if (reused == null) {
            RedisCompareOps.compareDelete(redisTemplate, completedKey, completedMediaId);
        }
        return reused;
    }

    private void flushTraceBestEffort(RunToken token, TaskStage stage) {
        try {
            telemetry.flushCurrent(token, stage);
        } catch (RuntimeException ignored) {
            // 最佳努力落盘，绝不掩盖主流程异常或围栏拦截异常。
        }
    }

    /**
     * 跨媒体复用校验：仅允许复用另一已提交完成的非修订 START 媒体结果，严格校验来源运行头、
     * 哈希一致性、非修订溯源（meta.revisionId == null）与权威上下文指纹，
     * 并在单一围栏事务（finishReuse）内同时校验本地无草稿/无冲突上下文后落库。
     */
    public AnalysisRunRecord reuseResultFenced(RunToken token,
                                               Long sourceMediaId,
                                               AnalysisTaskMsg msg) {
        if (sourceMediaId == null || sourceMediaId.equals(token.mediaId()) || msg.isRevision()) {
            return null;
        }
        MediaFile targetMedia = mediaFileMapper.selectById(token.mediaId());
        if (targetMedia == null) throw new IllegalArgumentException("media does not exist: " + token.mediaId());

        String targetHash = resolveCanonicalHash(token.mediaId(), msg.getContentHash());
        AnalysisRunRecord sourceRun = checkpointService.loadRun(sourceMediaId, token.goal(), token.mode());
        // 必须存在已提交完成的非修订来源运行头且内容哈希精确一致，拒绝无溯源或修订来源复用。
        if (sourceRun == null
                || sourceRun.phase() != AnalysisRunRecord.Phase.COMPLETED
                || sourceRun.isRevision()) {
            return null;
        }
        String sourceHash = AnalysisTaskKeys.normalizeContentHash(sourceMediaId, sourceRun.canonicalHash());
        if (!Objects.equals(sourceHash, targetHash)) {
            return null;
        }
        AgentState sourceState = checkpointService.loadResultDb(sourceMediaId, token.goal(), token.mode());
        VideoContext sourceContext = checkpointService.loadContextDb(sourceMediaId);
        if (sourceState == null || sourceState.result() == null || sourceContext == null) {
            return null;
        }
        AgentState.DraftMeta sourceMeta = sourceState.meta();
        if (sourceMeta == null
                || sourceMeta.revisionId() != null
                || sourceMeta.contextVersion() == null
                || !Objects.equals(sourceMeta.contextVersion(), sourceContext.fingerprint())) {
            return null;
        }

        VideoContext localized = reusableContext(targetMedia.getFilePath(), sourceContext);
        List<Integer> draftIndices = sourceMeta.draftIndices().isEmpty()
                ? sourceState.segmentIndices()
                : sourceMeta.draftIndices();
        List<String> draftSelectedIds = sourceMeta.draftSelectedIds();
        AgentState.DraftMeta reboundMeta = new AgentState.DraftMeta(
                token.messageId(),
                null,
                Math.max(1L, sourceMeta.draftVersion()),
                localized.fingerprint(),
                draftIndices,
                draftSelectedIds);
        AgentState reboundState = new AgentState(
                sourceState.goal(),
                sourceState.plan(),
                sourceState.result(),
                sourceState.critique(),
                sourceState.round(),
                sourceState.decisions(),
                sourceState.segmentIndices(),
                reboundMeta);

        targetMedia.setTranscriptText(localized.transcriptText());
        return checkpointService.finishReuse(
                token,
                localized,
                reboundState,
                state -> persistResultInTx(targetMedia, state),
                () -> afterCommittedFinish(targetMedia, token, msg, reboundState));
    }

    private String resolveCanonicalHash(Long mediaId, String fallbackHash) {
        String stored = mediaService == null ? null : mediaService.contentHash(mediaId);
        String candidate = stored != null && !stored.isBlank() ? stored : fallbackHash;
        return AnalysisTaskKeys.normalizeContentHash(mediaId, candidate);
    }

    private boolean isPublishableSharedResult(AgentState finalState, RunToken token) {
        if (finalState == null || finalState.meta() == null) return false;
        AgentState.DraftMeta meta = finalState.meta();
        return meta.revisionId() == null
                && meta.contextVersion() != null
                && !meta.contextVersion().isBlank()
                && Objects.equals(meta.messageId(), token.messageId());
    }

    private void afterCommittedFinish(MediaFile mediaFile, RunToken token, AnalysisTaskMsg msg, AgentState finalState) {
        if (mediaService != null) {
            try {
                mediaService.invalidateUserList(mediaFile.getUserId());
            } catch (RuntimeException e) {
                log.warn("media_list_invalidate_failed mediaId={}", mediaFile.getId(), e);
            }
        }
        // 仅当本次为非修订 START 且产出结果明确归属本次非修订运行时，才写入共享完成缓存键；
        // 绝不把用户定制修订结果或无溯源结果发布到共享缓存。
        if (!msg.isRevision() && redisTemplate != null && isPublishableSharedResult(finalState, token)) {
            try {
                String canonicalHash = resolveCanonicalHash(mediaFile.getId(), msg.getContentHash());
                String completedKey = AnalysisTaskKeys.completed(canonicalHash, token.goalDigest());
                redisTemplate.opsForValue().set(completedKey, String.valueOf(mediaFile.getId()), COMPLETED_TTL);
            } catch (RuntimeException e) {
                log.warn("completed_cache_write_failed mediaId={} errorType={}",
                        mediaFile.getId(), e.getClass().getSimpleName());
            }
        }
    }

    private VideoContext resolveContext(MediaFile mediaFile,
                                        String userGoal,
                                        String traceId,
                                        AnalysisMode mode,
                                        boolean preferDb) {
        VideoContext checkpoint = preferDb
                ? checkpointService.loadContextDb(mediaFile.getId())
                : checkpointService.loadContext(mediaFile.getId());
        if (checkpoint != null) {
            telemetry.increment(traceId, "contextCheckpointHits", 1);
            return new VideoContext(checkpoint.source(), userGoal, checkpoint.segments());
        }

        String contentHash = AnalysisTaskKeys.normalizeContentHash(
                mediaFile.getId(), mediaService.contentHash(mediaFile.getId()));
        VideoContext reused = reuseContentContext(mediaFile, userGoal, traceId, contentHash);
        if (reused != null) return reused;

        RLock contextLock = redissonClient.getLock(AnalysisTaskKeys.contextLock(contentHash));
        boolean locked = false;
        try {
            locked = contextLock.tryLock(CONTEXT_LOCK_WAIT_SECONDS, TimeUnit.SECONDS);
            VideoContext own = preferDb
                    ? checkpointService.loadContextDb(mediaFile.getId())
                    : checkpointService.loadContext(mediaFile.getId());
            if (own != null) {
                telemetry.increment(traceId, "contextCheckpointHits", 1);
                return new VideoContext(own.source(), userGoal, own.segments());
            }
            VideoContext afterWait = reuseContentContext(mediaFile, userGoal, traceId, contentHash);
            if (afterWait != null) return afterWait;

            if (!locked) {
                telemetry.increment(traceId, "contextLockContentions", 1);
                log.warn("context_build_in_progress mediaId={} contentHash={} waitedSeconds={}",
                        mediaFile.getId(), contentHash, CONTEXT_LOCK_WAIT_SECONDS);
                throw new IllegalStateException("同一视频的上下文正在构建中，稍后重试");
            }
            return buildContext(mediaFile, userGoal, traceId, contentHash, mode);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("等待视频上下文构建锁被中断", e);
        } finally {
            if (locked && contextLock.isHeldByCurrentThread()) contextLock.unlock();
        }
    }

    private VideoContext reuseContentContext(MediaFile mediaFile,
                                             String userGoal,
                                             String traceId,
                                             String contentHash) {
        Long ownerMediaId = contextOwner(contentHash);
        if (ownerMediaId == null || ownerMediaId.equals(mediaFile.getId())) return null;

        VideoContext ownerContext = checkpointService.loadContextDb(ownerMediaId);
        if (ownerContext == null) {
            if (redisTemplate != null) {
                redisTemplate.delete(AnalysisTaskKeys.contextOwner(contentHash));
            }
            return null;
        }

        VideoContext localized = reusableContext(mediaFile.getFilePath(), ownerContext);
        checkpointService.saveContext(mediaFile.getId(), localized);
        telemetry.increment(traceId, "contextContentReuses", 1);
        log.info("video_context_reused mediaId={} sourceMediaId={} contentHash={}",
                mediaFile.getId(), ownerMediaId, contentHash);
        return new VideoContext(localized.source(), userGoal, localized.segments());
    }

    private VideoContext buildContext(MediaFile mediaFile,
                                      String userGoal,
                                      String traceId,
                                      String contentHash,
                                      AnalysisMode mode) {
        taskEventService.publishAnalysis(mediaFile.getId(), userGoal, mode,
                TaskStatus.of(TaskStatus.State.PROCESSING, "正在并行提取语音与关键帧"),
                TaskStage.VIDEO_CONTEXT);
        long started = System.nanoTime();
        try {
            VideoContext context = videoContextService.build(mediaFile.getFilePath(), userGoal, traceId);
            try {
                checkpointService.saveContext(mediaFile.getId(), context);
            } catch (RuntimeException e) {
                videoContextService.deleteEvidenceFrames(context);
                throw e;
            }
            rememberContextOwner(contentHash, mediaFile.getId());
            telemetry.stage(traceId, TaskStage.VIDEO_CONTEXT.name(), started, true);
            return context;
        } catch (RuntimeException e) {
            telemetry.stage(traceId, TaskStage.VIDEO_CONTEXT.name(), started, false);
            throw e;
        }
    }

    private Long contextOwner(String contentHash) {
        if (redisTemplate == null) return null;
        try {
            String value = redisTemplate.opsForValue().get(AnalysisTaskKeys.contextOwner(contentHash));
            return value == null ? null : Long.valueOf(value);
        } catch (NumberFormatException e) {
            redisTemplate.delete(AnalysisTaskKeys.contextOwner(contentHash));
            return null;
        } catch (RuntimeException e) {
            log.warn("context_owner_read_failed contentHash={} errorType={}", contentHash, e.getClass().getSimpleName());
            return null;
        }
    }

    private void rememberContextOwner(String contentHash, Long mediaId) {
        if (redisTemplate == null) return;
        try {
            redisTemplate.opsForValue().set(
                    AnalysisTaskKeys.contextOwner(contentHash),
                    String.valueOf(mediaId),
                    CONTEXT_OWNER_TTL);
        } catch (RuntimeException e) {
            log.warn("context_owner_write_failed contentHash={} mediaId={} errorType={}",
                    contentHash, mediaId, e.getClass().getSimpleName());
        }
    }

    public String followUp(Long mediaId, String originalGoal, String question) {
        return followUp(mediaId, originalGoal, question, AnalysisMode.GENERAL);
    }

    public String followUp(Long mediaId,
                           String originalGoal,
                           String question,
                           AnalysisMode mode) {
        AnalysisMode resolvedMode = mode == null ? AnalysisMode.GENERAL : mode;
        VideoContext context = checkpointService.loadContext(mediaId);
        if (context == null) throw new VideoContextNotReadyException();

        String traceId = telemetry.start(mediaId, question, resolvedMode);
        telemetry.bind(traceId);
        try {
            AgentState previous = originalGoal == null
                    ? null : checkpointService.loadResult(mediaId, originalGoal, resolvedMode);
            String followUpGoal = contextualQuestion(originalGoal, previous, question);
            VideoContext followUpContext = new VideoContext(
                    context.source(), followUpGoal, context.segments());
            // 追问走无状态执行路径：只读利用 mediaId 检索长视频证据，绝不读写活跃分析任务的持久化 Checkpoint。
            return TaskStatus.completed(agentLoopService.runStateless(
                    mediaId, followUpContext, modeRegistry.of(resolvedMode))).result();
        } finally {
            telemetry.flush(traceId);
            telemetry.clear();
        }
    }

    public List<VideoEvidenceHit> searchEvidence(Long mediaId, String query) {
        VideoContext context = checkpointService.loadContext(mediaId);
        if (context == null) throw new VideoContextNotReadyException();

        String traceId = telemetry.start(mediaId, query);
        telemetry.bind(traceId);
        long started = System.nanoTime();
        try {
            VideoContext searchContext = new VideoContext(
                    context.source(), query, context.segments());
            List<VideoEvidenceHit> hits =
                    longVideoContextService.searchEvidence(mediaId, searchContext);
            telemetry.stage(traceId, TaskStage.RETRIEVAL.name(), started, true);
            return hits;
        } catch (RuntimeException e) {
            telemetry.stage(traceId, TaskStage.RETRIEVAL.name(), started, false);
            throw e;
        } finally {
            telemetry.flush(traceId);
            telemetry.clear();
        }
    }

    /** 保存用户反馈并返回修订后的计划，交由 Dispatch 在同一事务内预留运行头与修订记录。 */
    public AgentState.AgentPlan prepareRevisionPlan(AgentFeedback feedback, AnalysisMode mode) {
        AnalysisMode resolvedMode = mode == null ? AnalysisMode.GENERAL : mode;
        AgentFeedback normalized = feedback.normalized(resolvedMode);
        checkpointService.saveFeedback(normalized);
        String goal = normalized.correctedGoal() == null || normalized.correctedGoal().isBlank()
                ? normalized.goal()
                : normalized.correctedGoal().trim();
        return normalized.correctedTasks().isEmpty()
                ? null
                : new AgentState.AgentPlan(goal, normalized.correctedTasks());
    }

    /** 兼容旧调用方:未指定模式时按 GENERAL 暂存修正。 */
    public void stageRevision(AgentFeedback feedback) {
        stageRevision(feedback, AnalysisMode.GENERAL);
    }

    public void stageRevision(AgentFeedback feedback, AnalysisMode mode) {
        AnalysisMode resolvedMode = mode == null ? AnalysisMode.GENERAL : mode;
        AgentFeedback normalized = feedback.normalized(resolvedMode);
        checkpointService.saveFeedback(normalized);

        String goal = normalized.correctedGoal() == null || normalized.correctedGoal().isBlank()
                ? normalized.goal()
                : normalized.correctedGoal().trim();
        AgentState.AgentPlan correctedPlan = normalized.correctedTasks().isEmpty()
                ? null
                : new AgentState.AgentPlan(goal, normalized.correctedTasks());
        checkpointService.stageRevision(normalized.mediaId(), goal, resolvedMode, correctedPlan);
    }

    public String revisionGoal(AgentFeedback feedback) {
        AgentFeedback normalized = feedback.normalized();
        return normalized.correctedGoal() == null || normalized.correctedGoal().isBlank()
                ? normalized.goal()
                : normalized.correctedGoal();
    }

    public void cancelStagedRevision(Long mediaId, String goal) {
        cancelStagedRevision(mediaId, goal, AnalysisMode.GENERAL);
    }

    public void cancelStagedRevision(Long mediaId, String goal, AnalysisMode mode) {
        checkpointService.cancelStagedRevision(mediaId, goal, mode);
    }

    /** 兼容旧调用方:未指定模式时按 GENERAL 复用。 */
    public boolean reuseResult(Long mediaId, Long sourceMediaId, AgentState state) {
        return reuseResult(mediaId, sourceMediaId, state, AnalysisMode.GENERAL);
    }

    public boolean reuseResult(Long mediaId, Long sourceMediaId, AgentState state, AnalysisMode mode) {
        MediaFile mediaFile = mediaFileMapper.selectById(mediaId);
        if (mediaFile == null) throw new IllegalArgumentException("media does not exist: " + mediaId);

        VideoContext sourceContext = checkpointService.loadContext(sourceMediaId);
        if (sourceContext == null) return false;
        checkpointService.saveContext(mediaId, reusableContext(mediaFile.getFilePath(), sourceContext));
        checkpointService.saveResult(mediaId, state, mode);
        persistResult(mediaFile, state);
        return true;
    }

    private VideoContext reusableContext(String targetSource, VideoContext sourceContext) {
        return new VideoContext(targetSource, "", sourceContext.segments().stream()
                .map(segment -> new VideoContext.VideoSegment(
                        segment.startMs(),
                        segment.endMs(),
                        segment.transcript(),
                        segment.ocrTexts(),
                        segment.evidenceFrames().isEmpty()
                                ? List.of()
                                : List.of(targetSource + "#timestampMs=" + segment.startMs())))
                .toList());
    }

    private String contextualQuestion(String originalGoal, AgentState previous, String question) {
        if (originalGoal == null || previous == null || previous.result() == null
                || previous.critique() == null || !previous.critique().passed()) return question;
        String previousResult = previous.result().toMarkdown();
        if (previousResult.length() > 4_000) previousResult = previousResult.substring(0, 4_000);
        return """
                这是对同一视频的继续追问。请结合原始视频证据和已有分析回答当前问题。
                原始目标：%s
                已有分析：%s
                当前追问：%s
                """.formatted(originalGoal, previousResult, question);
    }

    private void persistResultInTx(MediaFile mediaFile, AgentState agentState) {
        if (agentState.result() == null) throw new IllegalStateException("Agent 未生成分析结果");
        mediaFile.setAiSummary(TaskStatus.completed(agentState).result());
        mediaFileMapper.updateById(mediaFile);
    }

    private void persistResult(MediaFile mediaFile, AgentState agentState) {
        persistResultInTx(mediaFile, agentState);
        mediaService.invalidateUserList(mediaFile.getUserId());
    }
}
