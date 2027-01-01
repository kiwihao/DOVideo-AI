package com.example.server.service;

import com.example.server.dto.AgentFeedback;
import com.example.server.dto.AgentState;
import com.example.server.dto.AnalysisMode;
import com.example.server.dto.AnalysisRunRecord;
import com.example.server.dto.AnalysisRunRecord.Phase;
import com.example.server.dto.AnalysisRunRecord.RunKey;
import com.example.server.dto.AnalysisRunRecord.RunToken;
import com.example.server.dto.AnalysisRunRecord.TerminalSnapshot;
import com.example.server.dto.AnalysisTaskMsg;
import com.example.server.dto.TaskStage;
import com.example.server.dto.VideoChunk;
import com.example.server.dto.VideoContext;
import com.example.server.mapper.AgentCheckpointMapper;
import com.example.server.repository.AgentCheckpointRepository;
import com.example.server.utils.AnalysisTaskKeys;
import com.example.server.utils.RedisCompareOps;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * 对外只暴露 Agent 领域里的计划、上下文、Critic、运行头（run）和结果 Checkpoint。
 *
 * <p>目标级 Checkpoint 的键 = (mediaId, goalDigest(goal, mode))。每个目标级方法都提供
 * “带 {@link AnalysisMode}” 与 “不带(默认 GENERAL)” 两个重载:前者让不同模式的同一目标互不
 * 覆盖,后者保证历史调用/遗漏调用安全降级为 GENERAL 且键逐字节不变。上下文、分块、反馈按
 * mediaId(内容级)存储,与模式无关,不受影响。
 */
@Service
public class AgentCheckpointService {

    private static final Logger log = LoggerFactory.getLogger(AgentCheckpointService.class);
    private static final int MAX_FEEDBACK_SAMPLES = 200;
    private static final Duration FEEDBACK_TTL = Duration.ofDays(30);

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;
    private final AgentCheckpointRepository checkpointRepository;

    public AgentCheckpointService(StringRedisTemplate redisTemplate,
                                  ObjectMapper objectMapper,
                                  AgentCheckpointRepository checkpointRepository) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
        this.checkpointRepository = checkpointRepository;
    }

    public VideoContext loadContext(Long mediaId) {
        return checkpointRepository.read(mediaId, mediaCheckpoint("context"), checkpointKey(mediaId),
                "context", VideoContext.class);
    }

    public VideoContext loadContextDb(Long mediaId) {
        return checkpointRepository.readDb(mediaId, mediaCheckpoint("context"), VideoContext.class);
    }

    public AgentState loadResult(Long mediaId, String goal) {
        return loadResult(mediaId, goal, AnalysisMode.GENERAL);
    }

    public AgentState loadResult(Long mediaId, String goal, AnalysisMode mode) {
        return checkpointRepository.read(mediaId, goalCheckpoint(goal, mode, "result"), goalKey(mediaId, goal, mode),
                "result", AgentState.class);
    }

    public AgentState loadResultDb(Long mediaId, String goal, AnalysisMode mode) {
        return checkpointRepository.readDb(mediaId, goalCheckpoint(goal, mode, "result"), AgentState.class);
    }

    public AgentState.AgentPlan loadPlan(Long mediaId, String goal) {
        return loadPlan(mediaId, goal, AnalysisMode.GENERAL);
    }

    public AgentState.AgentPlan loadPlan(Long mediaId, String goal, AnalysisMode mode) {
        return checkpointRepository.read(mediaId, goalCheckpoint(goal, mode, "plan"), goalKey(mediaId, goal, mode),
                "plan", AgentState.AgentPlan.class);
    }

    public AgentState.AgentPlan loadPlanDb(Long mediaId, String goal, AnalysisMode mode) {
        return checkpointRepository.readDb(mediaId, goalCheckpoint(goal, mode, "plan"), AgentState.AgentPlan.class);
    }

    public AgentState loadCriticState(Long mediaId, String goal) {
        return loadCriticState(mediaId, goal, AnalysisMode.GENERAL);
    }

    public AgentState loadCriticState(Long mediaId, String goal, AnalysisMode mode) {
        return checkpointRepository.read(mediaId, goalCheckpoint(goal, mode, "criticState"), goalKey(mediaId, goal, mode),
                "criticState", AgentState.class);
    }

    public AgentState loadCriticStateDb(Long mediaId, String goal, AnalysisMode mode) {
        return checkpointRepository.readDb(mediaId, goalCheckpoint(goal, mode, "criticState"), AgentState.class);
    }

    public TaskStage loadStage(Long mediaId, String goal) {
        return loadStage(mediaId, goal, AnalysisMode.GENERAL);
    }

    public TaskStage loadStage(Long mediaId, String goal, AnalysisMode mode) {
        return checkpointRepository.readStage(
                mediaId, goalCheckpoint(goal, mode, "stage"), goalKey(mediaId, goal, mode));
    }

    public TaskStage loadStageDb(Long mediaId, String goal, AnalysisMode mode) {
        return checkpointRepository.readStageDb(mediaId, goalCheckpoint(goal, mode, "stage"));
    }

    public AnalysisRunRecord loadRun(Long mediaId, String goal, AnalysisMode mode) {
        String digest = AnalysisTaskKeys.goalDigest(goal, mode);
        return checkpointRepository.readDb(mediaId, runCheckpoint(digest), AnalysisRunRecord.class);
    }

    public Map<String, Object> loadTraceDb(Long mediaId, String goalDigest, String messageId) {
        if (mediaId == null || goalDigest == null || goalDigest.isBlank()
                || messageId == null || messageId.isBlank()) {
            return null;
        }
        return checkpointRepository.readDb(
                mediaId,
                traceCheckpoint(goalDigest, messageId),
                new TypeReference<Map<String, Object>>() { });
    }

    /** 构造单次一致的 MySQL 真源状态快照，供 AnalysisStatusService 与 SSE 初始订阅在只读事务内原子读取。 */
    @Transactional(readOnly = true)
    public StatusSnapshot snapshot(Long mediaId, String goal, AnalysisMode mode) {
        AnalysisMode resolved = mode == null ? AnalysisMode.GENERAL : mode;
        String digest = AnalysisTaskKeys.goalDigest(goal, resolved);
        AnalysisRunRecord run = checkpointRepository.readDb(mediaId, runCheckpoint(digest), AnalysisRunRecord.class);
        AgentState result = checkpointRepository.readDb(mediaId, goalCheckpoint(goal, resolved, "result"), AgentState.class);
        TaskStage stage = checkpointRepository.readStageDb(mediaId, goalCheckpoint(goal, resolved, "stage"));
        RevisionCheckpoint revision = checkpointRepository.readDb(mediaId, revisionCheckpoint(goal, resolved), RevisionCheckpoint.class);
        boolean pendingRevision = revision != null && !revision.applied();
        return new StatusSnapshot(run, result, stage, pendingRevision);
    }

    public void saveStage(Long mediaId, String goal, TaskStage stage) {
        saveStage(mediaId, goal, AnalysisMode.GENERAL, stage);
    }

    public void saveStage(Long mediaId, String goal, AnalysisMode mode, TaskStage stage) {
        String key = goalKey(mediaId, goal, mode);
        checkpointRepository.writeStage(mediaId, goalCheckpoint(goal, mode, "stage"), key, stage);
        rememberGoalKey(mediaId, key);
    }

    public List<VideoChunk> loadChunks(Long mediaId) {
        return checkpointRepository.read(
                mediaId,
                mediaCheckpoint("chunks"),
                checkpointKey(mediaId),
                "chunks",
                new TypeReference<List<VideoChunk>>() { });
    }

    @Transactional
    public void saveContext(Long mediaId, VideoContext context) {
        checkpointRepository.lockRow(mediaId, mediaCheckpoint("context"));
        VideoContext reusableContext = new VideoContext(context.source(), "", context.segments());
        checkpointRepository.write(mediaId, mediaCheckpoint("context"), mediaCheckpoint("stage"),
                checkpointKey(mediaId), "context", TaskStage.CONTEXT_COMPLETED, reusableContext);
    }

    public void saveChunks(Long mediaId, List<VideoChunk> chunks) {
        checkpointRepository.write(mediaId, mediaCheckpoint("chunks"), mediaCheckpoint("stage"),
                checkpointKey(mediaId), "chunks", TaskStage.CHUNKS_COMPLETED, List.copyOf(chunks));
    }

    public void saveResult(Long mediaId, AgentState state) {
        saveResult(mediaId, state, AnalysisMode.GENERAL);
    }

    public void saveResult(Long mediaId, AgentState state, AnalysisMode mode) {
        TaskStage stage = state.critique() != null && state.critique().passed()
                ? TaskStage.ANALYSIS_COMPLETED : TaskStage.ANALYSIS_COMPLETED_WITH_WARNINGS;
        String key = goalKey(mediaId, state.goal(), mode);
        checkpointRepository.write(mediaId, goalCheckpoint(state.goal(), mode, "result"),
                goalCheckpoint(state.goal(), mode, "stage"),
                key, "result", stage, state);
        rememberGoalKey(mediaId, key);
    }

    public void savePlan(Long mediaId, String goal, AgentState.AgentPlan plan) {
        savePlan(mediaId, goal, AnalysisMode.GENERAL, plan);
    }

    public void savePlan(Long mediaId, String goal, AnalysisMode mode, AgentState.AgentPlan plan) {
        String key = goalKey(mediaId, goal, mode);
        checkpointRepository.write(mediaId, goalCheckpoint(goal, mode, "plan"), goalCheckpoint(goal, mode, "stage"),
                key, "plan", TaskStage.PLAN_COMPLETED, plan);
        rememberGoalKey(mediaId, key);
    }

    public void saveCriticState(Long mediaId, AgentState state) {
        saveCriticState(mediaId, state, AnalysisMode.GENERAL);
    }

    public void saveCriticState(Long mediaId, AgentState state, AnalysisMode mode) {
        TaskStage stage = state.critique() != null && state.critique().passed()
                ? TaskStage.CRITIC_PASSED : TaskStage.CRITIC_RETRY_REQUIRED;
        String key = goalKey(mediaId, state.goal(), mode);
        checkpointRepository.write(mediaId, goalCheckpoint(state.goal(), mode, "criticState"),
                goalCheckpoint(state.goal(), mode, "stage"),
                key, "criticState", stage, state);
        rememberGoalKey(mediaId, key);
    }

    public void saveExecutionState(Long mediaId, AgentState state) {
        saveExecutionState(mediaId, state, AnalysisMode.GENERAL);
    }

    public void saveExecutionState(Long mediaId, AgentState state, AnalysisMode mode) {
        String key = goalKey(mediaId, state.goal(), mode);
        checkpointRepository.write(mediaId,
                goalCheckpoint(state.goal(), mode, "criticState"),
                goalCheckpoint(state.goal(), mode, "stage"),
                key, "criticState", TaskStage.EXECUTOR_COMPLETED, state);
        rememberGoalKey(mediaId, key);
    }

    public void stageRevision(Long mediaId, String goal, AgentState.AgentPlan plan) {
        stageRevision(mediaId, goal, AnalysisMode.GENERAL, plan);
    }

    public void stageRevision(Long mediaId, String goal, AnalysisMode mode, AgentState.AgentPlan plan) {
        String key = revisionKey(mediaId, goal, mode);
        checkpointRepository.writeStandalone(
                mediaId,
                revisionCheckpoint(goal, mode),
                key,
                "revision",
                TaskStage.REVISION_PENDING,
                new RevisionCheckpoint(plan, false, null, null));
        rememberGoalKey(mediaId, key);
    }

    public boolean beginStagedRevision(Long mediaId, String goal) {
        return beginStagedRevision(mediaId, goal, AnalysisMode.GENERAL);
    }

    @Transactional
    public boolean beginStagedRevision(Long mediaId, String goal, AnalysisMode mode) {
        String key = revisionKey(mediaId, goal, mode);
        RevisionCheckpoint revision = checkpointRepository.read(
                mediaId, revisionCheckpoint(goal, mode), key, "revision", RevisionCheckpoint.class);
        if (revision == null) return false;
        if (revision.applied()) return true;

        checkpointRepository.deleteByPrefix(mediaId, goalCheckpoint(goal, mode, ""));
        String gKey = goalKey(mediaId, goal, mode);
        if (revision.plan() != null) {
            savePlan(mediaId, goal, mode, revision.plan());
        }
        checkpointRepository.writeStandalone(
                mediaId,
                revisionCheckpoint(goal, mode),
                key,
                "revision",
                TaskStage.REVISION_APPLIED,
                new RevisionCheckpoint(revision.plan(), true, revision.messageId(), revision.revisionId()));
        checkpointRepository.afterCommit(() -> {
            Map<String, String> fields = new LinkedHashMap<>();
            if (revision.plan() != null) {
                try {
                    fields.put("plan", objectMapper.writeValueAsString(revision.plan()));
                    fields.put("stage", TaskStage.PLAN_COMPLETED.name());
                } catch (Exception ignored) {
                }
            }
            checkpointRepository.cacheCommitted(gKey, null, fields, true);
        });
        return true;
    }

    public void completeStagedRevision(Long mediaId, String goal, AnalysisMode mode) {
        checkpointRepository.delete(
                mediaId, revisionCheckpoint(goal, mode), revisionKey(mediaId, goal, mode));
    }

    public void cancelStagedRevision(Long mediaId, String goal) {
        cancelStagedRevision(mediaId, goal, AnalysisMode.GENERAL);
    }

    public void cancelStagedRevision(Long mediaId, String goal, AnalysisMode mode) {
        checkpointRepository.delete(
                mediaId, revisionCheckpoint(goal, mode), revisionKey(mediaId, goal, mode));
    }

    // ====================== P1-1: 持久化运行头、围栏令牌与原子状态迁移 ======================

    /**
     * 投递前在行锁下预留运行头（QUEUED 或 REVISION_PENDING），保留上一代已完成结果不动。
     * 若当前运行头尚未终结，即使 Redis active 键已过期也拒绝新的并发入队。
     */
    @Transactional
    public ReserveResult reserve(AnalysisTaskMsg msg,
                                 AgentState.AgentPlan revisionPlan,
                                 long retryAtEpochMs) {
        AnalysisMode mode = AnalysisMode.fromNullable(msg.getMode());
        RunKey key = RunKey.of(msg.getMediaId(), msg.getUserGoal(), mode);
        String runKeyName = runCheckpoint(key.goalDigest());
        AnalysisRunRecord current = checkpointRepository.lockRun(key.mediaId(), runKeyName, AnalysisRunRecord.class);
        if (current != null && !current.isTerminal()) {
            return new ReserveResult(false, current);
        }

        // 若上一次因 CONTEXT_CHANGED / UNVERIFIED_DRAFT 终止，显式发起新运行时清理失效的派生检查点，保留历史审计。
        boolean invalidateStaleDerived = current != null
                && (current.phase() == Phase.CONTEXT_CHANGED || current.phase() == Phase.UNVERIFIED_DRAFT);
        if (invalidateStaleDerived) {
            checkpointRepository.deleteByPrefix(key.mediaId(), goalCheckpoint(key.goal(), key.mode(), ""));
            checkpointRepository.deleteRow(key.mediaId(), mediaCheckpoint("chunks"));
        }

        long nextGen = current == null ? 1L : current.generation() + 1L;
        long nextSeq = current == null ? 1L : current.seq() + 1L;
        Phase phase = msg.isRevision() ? Phase.REVISION_PENDING : Phase.QUEUED;
        TaskStage stage = msg.isRevision() ? TaskStage.REVISION_PENDING : TaskStage.QUEUED;
        TerminalSnapshot prevTerminal = current == null ? null : current.toTerminalSnapshot();
        List<String> completedIds = current == null ? List.of() : current.completedMessageIds();
        List<String> fulfilledRevs = current == null ? List.of() : current.fulfilledRevisionIds();

        AnalysisRunRecord next = new AnalysisRunRecord(
                msg.getAction(),
                msg.getMessageId(),
                msg.getRevisionId(),
                msg.getContentHash(),
                nextGen,
                0L,
                nextSeq,
                phase,
                stage,
                0,
                0,
                msg,
                retryAtEpochMs,
                prevTerminal,
                null,
                null,
                null,
                completedIds,
                fulfilledRevs);

        checkpointRepository.writeRow(key.mediaId(), runKeyName, stage, next);
        if (msg.isRevision()) {
            checkpointRepository.writeRow(
                    key.mediaId(),
                    revisionCheckpoint(key.goal(), key.mode()),
                    TaskStage.REVISION_PENDING,
                    new RevisionCheckpoint(revisionPlan, false, msg.getMessageId(), msg.getRevisionId()));
        }

        String gKey = goalKey(key.mediaId(), key.goal(), key.mode());
        String rKey = revisionKey(key.mediaId(), key.goal(), key.mode());
        checkpointRepository.afterCommit(() -> {
            if (invalidateStaleDerived) {
                checkpointRepository.cacheCommitted(gKey, nextGen, Map.of("stage", stage.name()), true);
                checkpointRepository.deleteCacheKey(checkpointKey(key.mediaId()));
            }
            rememberGoalKey(key.mediaId(), gKey);
            if (msg.isRevision()) {
                rememberGoalKey(key.mediaId(), rKey);
            }
        });
        return new ReserveResult(true, next);
    }

    /** 仅在明确发送被拒（如限流或确定未入队）且尚未被任何消费者 claim（fence == 0）时回滚预留。 */
    @Transactional
    public boolean rollbackUnclaimedReservation(AnalysisTaskMsg msg) {
        if (msg == null || !msg.hasMessageId()) return false;
        AnalysisMode mode = AnalysisMode.fromNullable(msg.getMode());
        RunKey key = RunKey.of(msg.getMediaId(), msg.getUserGoal(), mode);
        String runKeyName = runCheckpoint(key.goalDigest());
        AnalysisRunRecord current = checkpointRepository.lockRun(key.mediaId(), runKeyName, AnalysisRunRecord.class);
        if (current == null || !msg.getMessageId().equals(current.messageId())
                || current.fence() > 0 || !current.isPending()) {
            return false;
        }
        if (msg.isRevision()) {
            checkpointRepository.deleteRow(key.mediaId(), revisionCheckpoint(key.goal(), key.mode()));
        }
        if (current.previousTerminal() == null) {
            checkpointRepository.deleteRow(key.mediaId(), runKeyName);
        } else {
            TerminalSnapshot prev = current.previousTerminal();
            AnalysisRunRecord restored = new AnalysisRunRecord(
                    prev.action(),
                    prev.messageId(),
                    prev.revisionId(),
                    prev.canonicalHash(),
                    current.generation() + 1L,
                    prev.fence(),
                    current.seq() + 1L,
                    prev.phase(),
                    prev.stage(),
                    0,
                    0,
                    null,
                    null,
                    null,
                    prev.failureLedgerId(),
                    prev.errorCode(),
                    prev.errorDetail(),
                    current.completedMessageIds(),
                    current.fulfilledRevisionIds());
            checkpointRepository.writeRow(key.mediaId(), runKeyName,
                    prev.stage() == null ? TaskStage.COMPLETED : prev.stage(), restored);
        }
        String rKey = revisionKey(key.mediaId(), key.goal(), key.mode());
        checkpointRepository.afterCommit(() -> {
            if (msg.isRevision()) checkpointRepository.deleteCacheKey(rKey);
        });
        return true;
    }

    /**
     * 消费者持锁后在 DB 行锁下核验并接管任务，递增围栏 fence。
     * 严格区分：正常接管（CLAIMED）、已完成重复投递（DUPLICATE_COMPLETED）、已过期代际（DUPLICATE_SUPERSEDED）
     * 与无法归属的历史孤儿消息（LEGACY_ORPHAN_QUARANTINED）。
     */
    @Transactional
    public ClaimResult claim(AnalysisTaskMsg msg, long nextRetryAtEpochMs) {
        AnalysisMode mode = AnalysisMode.fromNullable(msg.getMode());
        RunKey key = RunKey.of(msg.getMediaId(), msg.getUserGoal(), mode);
        String runKeyName = runCheckpoint(key.goalDigest());
        AnalysisRunRecord current = checkpointRepository.lockRun(key.mediaId(), runKeyName, AnalysisRunRecord.class);

        // 1. 兼容历史无 messageId 的遗留消息：仅当无 v2 head 时按确定性遗留 ID 引导，绝不挂载到新代际上。
        if (!msg.hasMessageId()) {
            return claimLegacyMessage(key, msg, current, nextRetryAtEpochMs);
        }

        String msgId = msg.getMessageId();
        String revId = msg.getRevisionId();

        if (current != null) {
            if (current.completedMessageIds().contains(msgId)
                    || (msg.isRevision() && msg.hasRevisionId() && current.fulfilledRevisionIds().contains(revId))) {
                return new ClaimResult(ClaimKind.DUPLICATE_COMPLETED, null, current, false);
            }
            if (!msgId.equals(current.messageId())) {
                return new ClaimResult(ClaimKind.DUPLICATE_SUPERSEDED, null, current, false);
            }
            if (current.isTerminal()) {
                return new ClaimResult(ClaimKind.DUPLICATE_COMPLETED, null, current, false);
            }
            String expectedHash = AnalysisTaskKeys.normalizeContentHash(key.mediaId(), current.canonicalHash());
            String incomingHash = msg.getContentHash() == null || msg.getContentHash().isBlank()
                    ? expectedHash
                    : AnalysisTaskKeys.normalizeContentHash(key.mediaId(), msg.getContentHash());
            if (!Objects.equals(current.action(), msg.getAction())
                    || !Objects.equals(current.revisionId(), revId)
                    || !Objects.equals(expectedHash, incomingHash)) {
                return new ClaimResult(ClaimKind.LEGACY_ORPHAN_QUARANTINED, null, current, false);
            }
        } else {
            // v2 消息（携带 messageId）必须命中已预留的运行头；绝不凭空引导未预留或已回滚的孤儿消息。
            return new ClaimResult(ClaimKind.LEGACY_ORPHAN_QUARANTINED, null, null, false);
        }

        boolean appliedFreshRevision = false;
        boolean clearedPriorInFlight = false;
        AgentState.AgentPlan seededPlan = null;
        if (msg.isRevision()) {
            RevisionCheckpoint rev = checkpointRepository.readDb(
                    key.mediaId(), revisionCheckpoint(key.goal(), key.mode()), RevisionCheckpoint.class);
            if (rev == null) {
                return new ClaimResult(ClaimKind.LEGACY_ORPHAN_QUARANTINED, null, current, false);
            }
            if (rev.revisionId() != null && msg.hasRevisionId() && !rev.revisionId().equals(revId)) {
                return new ClaimResult(ClaimKind.DUPLICATE_SUPERSEDED, null, current, false);
            }
            if (!rev.applied()) {
                checkpointRepository.deleteByPrefix(key.mediaId(), goalCheckpoint(key.goal(), key.mode(), ""));
                if (rev.plan() != null) {
                    seededPlan = rev.plan();
                    checkpointRepository.writeRow(
                            key.mediaId(),
                            goalCheckpoint(key.goal(), key.mode(), "plan"),
                            TaskStage.PLAN_COMPLETED,
                            seededPlan);
                }
                checkpointRepository.writeRow(
                        key.mediaId(),
                        revisionCheckpoint(key.goal(), key.mode()),
                        TaskStage.REVISION_APPLIED,
                        new RevisionCheckpoint(rev.plan(), true, msgId, revId));
                appliedFreshRevision = true;
            }
        } else if (current.fence() == 0 && current.stage() != TaskStage.MANUAL_REPLAY) {
            // 新一代 START 首次 claim 时清理上一失败/历史代际遗留的在途 plan/criticState/revision，
            // 防止新代际误续旧失败任务或旧自定义修订（MANUAL_REPLAY 显式保留已校验重绑草稿）。
            checkpointRepository.deleteRow(key.mediaId(), goalCheckpoint(key.goal(), key.mode(), "plan"));
            checkpointRepository.deleteRow(key.mediaId(), goalCheckpoint(key.goal(), key.mode(), "criticState"));
            checkpointRepository.deleteRow(key.mediaId(), revisionCheckpoint(key.goal(), key.mode()));
            clearedPriorInFlight = true;
        }

        long gen = current.generation();
        long nextFence = current.fence() + 1L;
        long nextSeq = current.seq() + 1L;
        String canonicalHash = current.canonicalHash() != null
                ? current.canonicalHash()
                : AnalysisTaskKeys.normalizeContentHash(key.mediaId(), msg.getContentHash());
        TaskStage existingGoalStage = clearedPriorInFlight
                ? null
                : checkpointRepository.readStageDb(key.mediaId(), goalCheckpoint(key.goal(), key.mode(), "stage"));
        TaskStage nextStage = appliedFreshRevision
                ? (seededPlan != null ? TaskStage.PLAN_COMPLETED : TaskStage.REVISION_APPLIED)
                : (existingGoalStage != null
                && existingGoalStage != TaskStage.FAILED
                && existingGoalStage != TaskStage.RETRYING
                && existingGoalStage != TaskStage.DEAD_LETTERED
                && existingGoalStage != TaskStage.QUEUED
                && existingGoalStage != TaskStage.REVISION_PENDING
                && existingGoalStage != TaskStage.MANUAL_REPLAY
                && existingGoalStage != TaskStage.BUDGET_EXHAUSTED
                && existingGoalStage != TaskStage.CONTEXT_CHANGED
                && existingGoalStage != TaskStage.UNVERIFIED_DRAFT
                ? existingGoalStage : TaskStage.CONSUMING);

        AnalysisRunRecord claimed = new AnalysisRunRecord(
                msg.getAction(),
                msgId,
                revId,
                canonicalHash,
                gen,
                nextFence,
                nextSeq,
                Phase.PROCESSING,
                nextStage,
                current.failures(),
                current.recoveryCount(),
                current.dispatchPayload() != null ? current.dispatchPayload() : msg,
                nextRetryAtEpochMs,
                current.previousTerminal(),
                null,
                null,
                null,
                current.completedMessageIds(),
                current.fulfilledRevisionIds(),
                null);
        checkpointRepository.writeRow(key.mediaId(), runKeyName, nextStage, claimed);
        checkpointRepository.writeRow(
                key.mediaId(), goalCheckpoint(key.goal(), key.mode(), "stage"), nextStage, null);

        RunToken token = new RunToken(key, msgId, revId, gen, nextFence);
        String gKey = goalKey(key.mediaId(), key.goal(), key.mode());
        String completedKey = AnalysisTaskKeys.completed(canonicalHash, key.goalDigest());
        boolean clearGoalCache = appliedFreshRevision || clearedPriorInFlight;
        boolean deleteSharedCompleted = appliedFreshRevision;
        AgentState.AgentPlan planToCache = seededPlan;
        checkpointRepository.afterCommit(() -> {
            Map<String, String> fields = new LinkedHashMap<>();
            fields.put("stage", nextStage.name());
            if (planToCache != null) {
                try {
                    fields.put("plan", objectMapper.writeValueAsString(planToCache));
                } catch (Exception ignored) {
                }
            }
            checkpointRepository.cacheCommitted(gKey, gen, fields, clearGoalCache);
            rememberGoalKey(key.mediaId(), gKey);
            if (deleteSharedCompleted) {
                RedisCompareOps.compareDelete(redisTemplate, completedKey, String.valueOf(key.mediaId()));
            }
        });
        return new ClaimResult(ClaimKind.CLAIMED, token, claimed, appliedFreshRevision);
    }

    private ClaimResult claimLegacyMessage(RunKey key,
                                           AnalysisTaskMsg msg,
                                           AnalysisRunRecord current,
                                           long nextRetryAtEpochMs) {
        if (current != null) {
            if (!msg.isRevision() && current.phase() == Phase.COMPLETED) {
                return new ClaimResult(ClaimKind.DUPLICATE_COMPLETED, null, current, false);
            }
            return new ClaimResult(ClaimKind.LEGACY_ORPHAN_QUARANTINED, null, current, false);
        }
        String canonicalHash = AnalysisTaskKeys.normalizeContentHash(key.mediaId(), msg.getContentHash());
        String runKeyName = runCheckpoint(key.goalDigest());
        if (msg.isRevision()) {
            RevisionCheckpoint legacyRev = checkpointRepository.readDb(
                    key.mediaId(), revisionCheckpoint(key.goal(), key.mode()), RevisionCheckpoint.class);
            if (legacyRev == null || legacyRev.revisionId() != null) {
                return new ClaimResult(ClaimKind.LEGACY_ORPHAN_QUARANTINED, null, null, false);
            }
            String legacyId = "legacy-rev:" + key.goalDigest();
            msg.setMessageId(legacyId);
            msg.setRevisionId(legacyId);
            AnalysisRunRecord seeded = new AnalysisRunRecord(
                    AnalysisTaskMsg.REVISE_ANALYSIS, legacyId, legacyId, canonicalHash,
                    1L, 0L, 1L, Phase.REVISION_PENDING, TaskStage.REVISION_PENDING,
                    0, 0, msg, nextRetryAtEpochMs, null, null, null, null, List.of(), List.of(), null);
            checkpointRepository.writeRow(key.mediaId(), runKeyName, TaskStage.REVISION_PENDING, seeded);
            return claim(msg, nextRetryAtEpochMs);
        }
        AgentState legacyResult = checkpointRepository.readDb(
                key.mediaId(), goalCheckpoint(key.goal(), key.mode(), "result"), AgentState.class);
        if (legacyResult != null && legacyResult.result() != null) {
            return new ClaimResult(ClaimKind.DUPLICATE_COMPLETED, null, null, false);
        }
        // 无 messageId 的遗留 START 只有在 DB 存在明确的历史进行中证据（stage/plan/criticState）时才允许引导，
        // 避免无证据的脏/伪造旧消息白白消耗模型调用。
        TaskStage legacyStage = checkpointRepository.readStageDb(
                key.mediaId(), goalCheckpoint(key.goal(), key.mode(), "stage"));
        AgentState.AgentPlan legacyPlan = loadPlanDb(key.mediaId(), key.goal(), key.mode());
        AgentState legacyCritic = loadCriticStateDb(key.mediaId(), key.goal(), key.mode());
        if (legacyStage == null && legacyPlan == null && legacyCritic == null) {
            return new ClaimResult(ClaimKind.LEGACY_ORPHAN_QUARANTINED, null, null, false);
        }
        String legacyId = "legacy-start:" + key.goalDigest();
        msg.setMessageId(legacyId);
        AnalysisRunRecord seeded = new AnalysisRunRecord(
                AnalysisTaskMsg.START_ANALYSIS, legacyId, null, canonicalHash,
                1L, 0L, 1L, Phase.PROCESSING, legacyStage == null ? TaskStage.CONSUMING : legacyStage,
                0, 0, msg, nextRetryAtEpochMs, null, null, null, null, List.of(), List.of(), null);
        checkpointRepository.writeRow(key.mediaId(), runKeyName, seeded.stage(), seeded);
        // 引导遗留 START 保留原有 plan/criticState 供恢复，所以直接设 fence=1 避免触发新建清理分支。
        RunToken token = new RunToken(key, legacyId, null, 1L, 1L);
        AnalysisRunRecord claimed = new AnalysisRunRecord(
                AnalysisTaskMsg.START_ANALYSIS, legacyId, null, canonicalHash,
                1L, 1L, 2L, Phase.PROCESSING, seeded.stage(),
                0, 0, msg, nextRetryAtEpochMs, null, null, null, null, List.of(), List.of(), null);
        checkpointRepository.writeRow(key.mediaId(), runKeyName, claimed.stage(), claimed);
        return new ClaimResult(ClaimKind.CLAIMED, token, claimed, false);
    }

    /** 直接从 MySQL 真源加载恢复所需全部状态并校验当前围栏令牌。 */
    public ResumeSnapshot loadForResume(RunToken token) {
        AnalysisRunRecord run = checkpointRepository.readDb(
                token.mediaId(), runCheckpoint(token.goalDigest()), AnalysisRunRecord.class);
        verifyToken(token, run);
        VideoContext context = loadContextDb(token.mediaId());
        AgentState.AgentPlan plan = loadPlanDb(token.mediaId(), token.goal(), token.mode());
        AgentState criticState = loadCriticStateDb(token.mediaId(), token.goal(), token.mode());
        AgentState result = loadResultDb(token.mediaId(), token.goal(), token.mode());
        return new ResumeSnapshot(run, context, plan, criticState, result);
    }

    @Transactional
    public AnalysisRunRecord savePlanFenced(RunToken token, AgentState.AgentPlan plan) {
        AnalysisRunRecord run = lockAndVerifyToken(token);
        String planJson = checkpointRepository.writeRow(
                token.mediaId(),
                goalCheckpoint(token.goal(), token.mode(), "plan"),
                TaskStage.PLAN_COMPLETED,
                plan);
        checkpointRepository.writeRow(
                token.mediaId(),
                goalCheckpoint(token.goal(), token.mode(), "stage"),
                TaskStage.PLAN_COMPLETED,
                null);
        AnalysisRunRecord updated = advanceRunStage(run, Phase.PROCESSING, TaskStage.PLAN_COMPLETED);
        checkpointRepository.writeRow(token.mediaId(), runCheckpoint(token.goalDigest()), TaskStage.PLAN_COMPLETED, updated);

        String gKey = goalKey(token.mediaId(), token.goal(), token.mode());
        checkpointRepository.afterCommit(() -> {
            checkpointRepository.cacheCommitted(gKey, token.generation(),
                    Map.of("plan", planJson, "stage", TaskStage.PLAN_COMPLETED.name()), false);
            rememberGoalKey(token.mediaId(), gKey);
        });
        return updated;
    }

    /** 原子提交 Executor 草稿、上下文行锁与指纹核验、EXECUTOR_COMPLETED 阶段和持久化 Trace。 */
    @Transactional
    public AnalysisRunRecord saveExecutionState(RunToken token,
                                                AgentState draft,
                                                Map<String, Object> traceSnapshot) {
        // 统一按 media:context -> run:{digest} 顺序加行锁，阻断跨介质上下文并发写与死锁。
        checkpointRepository.lockRow(token.mediaId(), mediaCheckpoint("context"));
        AnalysisRunRecord run = lockAndVerifyWritableToken(token);
        verifyDraftIdentity(token, draft == null ? null : draft.meta());
        verifyContextMatchesDb(token.mediaId(), draft.meta() == null ? null : draft.meta().contextVersion());

        String draftJson = checkpointRepository.writeRow(
                token.mediaId(),
                goalCheckpoint(token.goal(), token.mode(), "criticState"),
                TaskStage.EXECUTOR_COMPLETED,
                draft);
        checkpointRepository.writeRow(
                token.mediaId(),
                goalCheckpoint(token.goal(), token.mode(), "stage"),
                TaskStage.EXECUTOR_COMPLETED,
                null);
        if (traceSnapshot != null) {
            checkpointRepository.writeRow(
                    token.mediaId(),
                    traceCheckpoint(token.goalDigest(), token.messageId()),
                    TaskStage.EXECUTOR_COMPLETED,
                    traceSnapshot);
        }
        AnalysisRunRecord updated = advanceRunStage(run, Phase.PROCESSING, TaskStage.EXECUTOR_COMPLETED);
        checkpointRepository.writeRow(
                token.mediaId(), runCheckpoint(token.goalDigest()), TaskStage.EXECUTOR_COMPLETED, updated);

        String gKey = goalKey(token.mediaId(), token.goal(), token.mode());
        checkpointRepository.afterCommit(() -> {
            checkpointRepository.cacheCommitted(gKey, token.generation(),
                    Map.of("criticState", draftJson, "stage", TaskStage.EXECUTOR_COMPLETED.name()), false);
            rememberGoalKey(token.mediaId(), gKey);
        });
        return updated;
    }

    /**
     * Critic 写回带严格 CAS 校验：必须匹配当前围栏令牌、未审查草稿（stored.critique == null）、
     * messageId/revisionId、expectedDraftVersion、轮次以及 DB 权威上下文行锁与指纹。
     */
    @Transactional
    public AnalysisRunRecord saveCriticState(RunToken token,
                                             long expectedDraftVersion,
                                             AgentState updatedState,
                                             Map<String, Object> traceSnapshot) {
        checkpointRepository.lockRow(token.mediaId(), mediaCheckpoint("context"));
        AnalysisRunRecord run = lockAndVerifyWritableToken(token);
        AgentState stored = checkpointRepository.readDb(
                token.mediaId(), goalCheckpoint(token.goal(), token.mode(), "criticState"), AgentState.class);
        if (stored == null || stored.critique() != null || stored.round() != updatedState.round()) {
            throw new CriticCasException("Critic CAS 失败：目标草稿不存在、已被审查或轮次不匹配");
        }
        AgentState.DraftMeta storedMeta = stored.meta();
        AgentState.DraftMeta nextMeta = updatedState.meta();
        if (storedMeta == null || nextMeta == null
                || storedMeta.draftVersion() != expectedDraftVersion
                || nextMeta.draftVersion() != expectedDraftVersion
                || !Objects.equals(storedMeta.messageId(), token.messageId())
                || !Objects.equals(storedMeta.revisionId(), token.revisionId())
                || !Objects.equals(nextMeta.messageId(), token.messageId())
                || !Objects.equals(nextMeta.revisionId(), token.revisionId())) {
            throw new CriticCasException("Critic CAS 失败：草稿身份或版本号不匹配 expected=" + expectedDraftVersion);
        }
        if (!Objects.equals(storedMeta.contextVersion(), nextMeta.contextVersion())) {
            throw new ContextChangedException(storedMeta.contextVersion(), nextMeta.contextVersion());
        }
        verifyContextMatchesDb(token.mediaId(), nextMeta.contextVersion());

        TaskStage stage = resolveCriticStage(updatedState);
        String stateJson = checkpointRepository.writeRow(
                token.mediaId(),
                goalCheckpoint(token.goal(), token.mode(), "criticState"),
                stage,
                updatedState);
        checkpointRepository.writeRow(
                token.mediaId(),
                goalCheckpoint(token.goal(), token.mode(), "stage"),
                stage,
                null);
        if (traceSnapshot != null) {
            checkpointRepository.writeRow(
                    token.mediaId(),
                    traceCheckpoint(token.goalDigest(), token.messageId()),
                    stage,
                    traceSnapshot);
        }
        AnalysisRunRecord updatedRun = advanceRunStage(run, Phase.PROCESSING, stage);
        checkpointRepository.writeRow(token.mediaId(), runCheckpoint(token.goalDigest()), stage, updatedRun);

        String gKey = goalKey(token.mediaId(), token.goal(), token.mode());
        checkpointRepository.afterCommit(() -> {
            checkpointRepository.cacheCommitted(gKey, token.generation(),
                    Map.of("criticState", stateJson, "stage", stage.name()), false);
            rememberGoalKey(token.mediaId(), gKey);
        });
        return updatedRun;
    }

    /** 持久化围栏内 Trace 快照（例如在进入 Critic 前立即把 criticCheckpointResumes 落盘）。 */
    @Transactional
    public void saveTraceFenced(RunToken token, TaskStage stage, Map<String, Object> traceSnapshot) {
        if (token == null || traceSnapshot == null) return;
        lockAndVerifyWritableToken(token);
        checkpointRepository.writeRow(
                token.mediaId(),
                traceCheckpoint(token.goalDigest(), token.messageId()),
                stage == null ? TaskStage.CONSUMING : stage,
                traceSnapshot);
    }

    /** 在同一事务内原子提交最终结果、媒体摘要、运行头终态、Trace 与修订清理，提交后再刷新缓存。 */
    @Transactional
    public AnalysisRunRecord finish(RunToken token,
                                    AgentState finalState,
                                    Map<String, Object> traceSnapshot,
                                    Consumer<AgentState> mediaSummaryPersister,
                                    Runnable postCommitHook) {
        checkpointRepository.lockRow(token.mediaId(), mediaCheckpoint("context"));
        AnalysisRunRecord run = lockAndVerifyWritableToken(token);
        if (finalState.meta() != null && finalState.meta().contextVersion() != null) {
            verifyContextMatchesDb(token.mediaId(), finalState.meta().contextVersion());
        }
        TaskStage resultStage = finalState.critique() != null && finalState.critique().passed()
                ? TaskStage.ANALYSIS_COMPLETED
                : TaskStage.ANALYSIS_COMPLETED_WITH_WARNINGS;

        String resultJson = checkpointRepository.writeRow(
                token.mediaId(),
                goalCheckpoint(token.goal(), token.mode(), "result"),
                resultStage,
                finalState);
        checkpointRepository.writeRow(
                token.mediaId(),
                goalCheckpoint(token.goal(), token.mode(), "stage"),
                resultStage,
                null);
        if (traceSnapshot != null) {
            checkpointRepository.writeRow(
                    token.mediaId(),
                    traceCheckpoint(token.goalDigest(), token.messageId()),
                    resultStage,
                    traceSnapshot);
        }
        if (mediaSummaryPersister != null) {
            mediaSummaryPersister.accept(finalState);
        }
        if (run.isRevision()) {
            checkpointRepository.deleteRow(token.mediaId(), revisionCheckpoint(token.goal(), token.mode()));
        }

        AnalysisRunRecord finished = new AnalysisRunRecord(
                run.action(),
                run.messageId(),
                run.revisionId(),
                run.canonicalHash(),
                run.generation(),
                run.fence(),
                run.seq() + 1L,
                Phase.COMPLETED,
                resultStage,
                run.failures(),
                run.recoveryCount(),
                null,
                null,
                null,
                null,
                null,
                null,
                AnalysisRunRecord.appendBounded(run.completedMessageIds(), run.messageId()),
                run.isRevision()
                        ? AnalysisRunRecord.appendBounded(run.fulfilledRevisionIds(), run.revisionId())
                        : run.fulfilledRevisionIds(),
                null);
        checkpointRepository.writeRow(token.mediaId(), runCheckpoint(token.goalDigest()), resultStage, finished);

        String gKey = goalKey(token.mediaId(), token.goal(), token.mode());
        String rKey = revisionKey(token.mediaId(), token.goal(), token.mode());
        checkpointRepository.afterCommit(() -> {
            checkpointRepository.cacheCommitted(gKey, token.generation(),
                    Map.of("result", resultJson, "stage", resultStage.name()), false);
            rememberGoalKey(token.mediaId(), gKey);
            if (run.isRevision()) checkpointRepository.deleteCacheKey(rKey);
            if (postCommitHook != null) postCommitHook.run();
        });
        return finished;
    }

    /**
     * 围栏化的跨媒体结果复用提交：锁住目标媒体上下文与运行头，校验不存在本地草稿或冲突上下文，
     * 在单一事务内写入目标上下文（若缺失）、复用结果、媒体摘要与 COMPLETED 运行头。
     */
    @Transactional
    public AnalysisRunRecord finishReuse(RunToken token,
                                         VideoContext sourceContext,
                                         AgentState reusedState,
                                         Consumer<AgentState> mediaSummaryPersister,
                                         Runnable postCommitHook) {
        checkpointRepository.lockRow(token.mediaId(), mediaCheckpoint("context"));
        AnalysisRunRecord run = lockAndVerifyWritableToken(token);
        if (run.isRevision()) {
            return null;
        }
        AgentState existingLocalResult = loadResultDb(token.mediaId(), token.goal(), token.mode());
        AgentState existingLocalDraft = loadCriticStateDb(token.mediaId(), token.goal(), token.mode());
        if ((existingLocalResult != null && existingLocalResult.result() != null)
                || (existingLocalDraft != null && existingLocalDraft.result() != null)) {
            return null;
        }
        VideoContext targetContext = loadContextDb(token.mediaId());
        String sourceFingerprint = sourceContext.fingerprint();
        boolean wroteContext = false;
        if (targetContext != null) {
            if (!Objects.equals(targetContext.fingerprint(), sourceFingerprint)) {
                return null;
            }
        } else {
            VideoContext reusableContext = new VideoContext(sourceContext.source(), "", sourceContext.segments());
            checkpointRepository.writeRow(
                    token.mediaId(), mediaCheckpoint("context"), TaskStage.CONTEXT_COMPLETED, reusableContext);
            checkpointRepository.writeRow(
                    token.mediaId(), mediaCheckpoint("stage"), TaskStage.CONTEXT_COMPLETED, null);
            wroteContext = true;
        }

        TaskStage resultStage = reusedState.critique() != null && reusedState.critique().passed()
                ? TaskStage.ANALYSIS_COMPLETED
                : TaskStage.ANALYSIS_COMPLETED_WITH_WARNINGS;
        String resultJson = checkpointRepository.writeRow(
                token.mediaId(),
                goalCheckpoint(token.goal(), token.mode(), "result"),
                resultStage,
                reusedState);
        checkpointRepository.writeRow(
                token.mediaId(),
                goalCheckpoint(token.goal(), token.mode(), "stage"),
                resultStage,
                null);
        if (mediaSummaryPersister != null) {
            mediaSummaryPersister.accept(reusedState);
        }

        AnalysisRunRecord finished = new AnalysisRunRecord(
                run.action(),
                run.messageId(),
                run.revisionId(),
                run.canonicalHash(),
                run.generation(),
                run.fence(),
                run.seq() + 1L,
                Phase.COMPLETED,
                resultStage,
                run.failures(),
                run.recoveryCount(),
                null,
                null,
                null,
                null,
                null,
                null,
                AnalysisRunRecord.appendBounded(run.completedMessageIds(), run.messageId()),
                run.fulfilledRevisionIds(),
                null);
        checkpointRepository.writeRow(token.mediaId(), runCheckpoint(token.goalDigest()), resultStage, finished);

        String gKey = goalKey(token.mediaId(), token.goal(), token.mode());
        boolean cacheContext = wroteContext;
        checkpointRepository.afterCommit(() -> {
            if (cacheContext) {
                checkpointRepository.deleteCacheKey(checkpointKey(token.mediaId()));
            }
            checkpointRepository.cacheCommitted(gKey, token.generation(),
                    Map.of("result", resultJson, "stage", resultStage.name()), false);
            rememberGoalKey(token.mediaId(), gKey);
            if (postCommitHook != null) postCommitHook.run();
        });
        return finished;
    }

    @Transactional
    public AnalysisRunRecord updateStageFenced(RunToken token, TaskStage stage) {
        AnalysisRunRecord run = lockAndVerifyToken(token);
        checkpointRepository.writeRow(
                token.mediaId(),
                goalCheckpoint(token.goal(), token.mode(), "stage"),
                stage,
                null);
        AnalysisRunRecord updated = advanceRunStage(run, Phase.PROCESSING, stage);
        checkpointRepository.writeRow(token.mediaId(), runCheckpoint(token.goalDigest()), stage, updated);
        String gKey = goalKey(token.mediaId(), token.goal(), token.mode());
        checkpointRepository.afterCommit(() ->
                checkpointRepository.cacheCommitted(gKey, token.generation(), Map.of("stage", stage.name()), false));
        return updated;
    }

    @Transactional
    public AnalysisRunRecord recordTransientFailure(RunToken token,
                                                    int maxDeliveryAttempts,
                                                    long nextRetryAtEpochMs,
                                                    Map<String, Object> traceSnapshot) {
        AnalysisRunRecord run = lockAndVerifyToken(token);
        int failures = run.failures() + 1;
        boolean willRetry = failures < maxDeliveryAttempts;
        Phase nextPhase = willRetry ? Phase.RETRYING : Phase.PROCESSING;
        TaskStage nextStage = willRetry ? TaskStage.RETRYING : TaskStage.FAILED;
        AnalysisRunRecord updated = new AnalysisRunRecord(
                run.action(),
                run.messageId(),
                run.revisionId(),
                run.canonicalHash(),
                run.generation(),
                run.fence(),
                run.seq() + 1L,
                nextPhase,
                nextStage,
                failures,
                run.recoveryCount(),
                run.dispatchPayload(),
                willRetry ? nextRetryAtEpochMs : run.retryAtEpochMs(),
                run.previousTerminal(),
                run.failureLedgerId(),
                null,
                null,
                run.completedMessageIds(),
                run.fulfilledRevisionIds());
        checkpointRepository.writeRow(token.mediaId(), runCheckpoint(token.goalDigest()), nextStage, updated);
        checkpointRepository.writeRow(
                token.mediaId(), goalCheckpoint(token.goal(), token.mode(), "stage"), nextStage, null);
        if (traceSnapshot != null) {
            checkpointRepository.writeRow(
                    token.mediaId(), traceCheckpoint(token.goalDigest(), token.messageId()), nextStage, traceSnapshot);
        }
        String gKey = goalKey(token.mediaId(), token.goal(), token.mode());
        checkpointRepository.afterCommit(() ->
                checkpointRepository.cacheCommitted(gKey, token.generation(), Map.of("stage", nextStage.name()), false));
        return updated;
    }

    @Transactional
    public AnalysisRunRecord recordTerminalFailure(RunToken token,
                                                   Phase terminalPhase,
                                                   TaskStage stage,
                                                   String errorCode,
                                                   String errorDetail,
                                                   Long failureLedgerId,
                                                   Map<String, Object> traceSnapshot) {
        AnalysisRunRecord run = lockAndVerifyToken(token);
        AnalysisRunRecord terminal = new AnalysisRunRecord(
                run.action(),
                run.messageId(),
                run.revisionId(),
                run.canonicalHash(),
                run.generation(),
                run.fence(),
                run.seq() + 1L,
                terminalPhase,
                stage,
                run.failures(),
                run.recoveryCount(),
                null,
                null,
                null,
                failureLedgerId,
                errorCode,
                errorDetail,
                AnalysisRunRecord.appendBounded(run.completedMessageIds(), run.messageId()),
                run.fulfilledRevisionIds());
        checkpointRepository.writeRow(token.mediaId(), runCheckpoint(token.goalDigest()), stage, terminal);
        checkpointRepository.writeRow(
                token.mediaId(), goalCheckpoint(token.goal(), token.mode(), "stage"), stage, null);
        if (traceSnapshot != null) {
            checkpointRepository.writeRow(
                    token.mediaId(), traceCheckpoint(token.goalDigest(), token.messageId()), stage, traceSnapshot);
        }
        String gKey = goalKey(token.mediaId(), token.goal(), token.mode());
        checkpointRepository.afterCommit(() ->
                checkpointRepository.cacheCommitted(gKey, token.generation(), Map.of("stage", stage.name()), false));
        return terminal;
    }

    /**
     * 先围栏锁校验再记录失败台账并原子转入 DEAD_LETTERED（带 dlqPending=true 幂等外发标记），
     * 防止过期消费者在失锁后污染失败台账、发送假死信或覆盖继任运行头。
     */
    @Transactional
    public AnalysisRunRecord recordDeadLetterTerminal(RunToken token,
                                                      AnalysisTaskMsg msg,
                                                      String errorDetail,
                                                      long nextDlqRetryAtEpochMs,
                                                      Supplier<Long> ledgerWriter,
                                                      Map<String, Object> traceSnapshot) {
        AnalysisRunRecord run = lockAndVerifyWritableToken(token);
        Long ledgerId = ledgerWriter == null ? null : ledgerWriter.get();
        AnalysisTaskMsg payload = run.dispatchPayload() != null ? run.dispatchPayload() : msg;
        AnalysisRunRecord terminal = new AnalysisRunRecord(
                run.action(),
                run.messageId(),
                run.revisionId(),
                run.canonicalHash(),
                run.generation(),
                run.fence(),
                run.seq() + 1L,
                Phase.DEAD_LETTERED,
                TaskStage.DEAD_LETTERED,
                run.failures(),
                run.recoveryCount(),
                payload,
                nextDlqRetryAtEpochMs,
                null,
                ledgerId,
                "DEAD_LETTERED",
                errorDetail,
                AnalysisRunRecord.appendBounded(run.completedMessageIds(), run.messageId()),
                run.fulfilledRevisionIds(),
                Boolean.TRUE);
        checkpointRepository.writeRow(token.mediaId(), runCheckpoint(token.goalDigest()), TaskStage.DEAD_LETTERED, terminal);
        checkpointRepository.writeRow(
                token.mediaId(), goalCheckpoint(token.goal(), token.mode(), "stage"), TaskStage.DEAD_LETTERED, null);
        if (traceSnapshot != null) {
            checkpointRepository.writeRow(
                    token.mediaId(), traceCheckpoint(token.goalDigest(), token.messageId()), TaskStage.DEAD_LETTERED, traceSnapshot);
        }
        String gKey = goalKey(token.mediaId(), token.goal(), token.mode());
        checkpointRepository.afterCommit(() ->
                checkpointRepository.cacheCommitted(gKey, token.generation(), Map.of("stage", TaskStage.DEAD_LETTERED.name()), false));
        return terminal;
    }

    /** 死信消息成功发往 RocketMQ 后清除待外发标记（幂等）。 */
    @Transactional
    public boolean markDlqDispatched(Long mediaId,
                                     String runCheckpointKey,
                                     String expectedMessageId,
                                     long expectedGeneration) {
        AnalysisRunRecord current = checkpointRepository.lockRun(mediaId, runCheckpointKey, AnalysisRunRecord.class);
        if (current == null || current.phase() != Phase.DEAD_LETTERED
                || !current.isDlqPending()
                || !Objects.equals(current.messageId(), expectedMessageId)
                || current.generation() != expectedGeneration) {
            return false;
        }
        AnalysisRunRecord cleared = new AnalysisRunRecord(
                current.action(),
                current.messageId(),
                current.revisionId(),
                current.canonicalHash(),
                current.generation(),
                current.fence(),
                current.seq(),
                current.phase(),
                current.stage(),
                current.failures(),
                current.recoveryCount(),
                null,
                null,
                current.previousTerminal(),
                current.failureLedgerId(),
                current.errorCode(),
                current.errorDetail(),
                current.completedMessageIds(),
                current.fulfilledRevisionIds(),
                Boolean.FALSE);
        checkpointRepository.writeRow(mediaId, runCheckpointKey, current.stage(), cleared);
        return true;
    }

    /**
     * 管理员重放失败任务：必须命中当前失败运行头且 failureLedgerId/action 精确匹配；
     * REVISE 重放先校验 RevisionCheckpoint 存在且匹配再落库；分配新 messageId、保留 revisionId 与 applied 状态，
     * 仅重绑属于当前失败运行头且匹配权威上下文的有效草稿，并返回完整回滚快照。
     */
    @Transactional
    public ReplayReservation reserveReplay(Long failureLedgerId,
                                           Long mediaId,
                                           String action,
                                           String goal,
                                           AnalysisMode mode,
                                           String canonicalHash,
                                           String newMessageId,
                                           long retryAtEpochMs) {
        if (failureLedgerId == null) {
            throw new IllegalArgumentException("缺少失败任务台账 ID，拒绝重放");
        }
        AnalysisMode resolvedMode = mode == null ? AnalysisMode.GENERAL : mode;
        RunKey key = RunKey.of(mediaId, goal, resolvedMode);
        String runKeyName = runCheckpoint(key.goalDigest());
        checkpointRepository.lockRow(mediaId, mediaCheckpoint("context"));
        AnalysisRunRecord current = checkpointRepository.lockRun(mediaId, runKeyName, AnalysisRunRecord.class);
        if (current == null) {
            throw new IllegalArgumentException("未找到对应任务的失败运行头，拒绝无归属重放");
        }
        if (!current.isTerminalFailure()) {
            throw new IllegalArgumentException("当前任务已非失败终态，拒绝过期重放");
        }
        if (current.failureLedgerId() == null || !Objects.equals(current.failureLedgerId(), failureLedgerId)) {
            throw new IllegalArgumentException("该失败台账已被更新的任务替代或缺少归属记录，不能重放");
        }
        if (!Objects.equals(current.action(), action)) {
            throw new IllegalArgumentException("重放任务动作与当前失败运行头不一致");
        }

        RevisionCheckpoint existingRev = null;
        String retainedRevisionId = current.revisionId();
        if (AnalysisTaskMsg.REVISE_ANALYSIS.equals(action)) {
            existingRev = checkpointRepository.readDb(
                    mediaId, revisionCheckpoint(key.goal(), resolvedMode), RevisionCheckpoint.class);
            if (existingRev == null) {
                throw new IllegalArgumentException("修订检查点缺失，无法重放修订任务");
            }
            if (retainedRevisionId != null && existingRev.revisionId() != null
                    && !Objects.equals(retainedRevisionId, existingRev.revisionId())) {
                throw new IllegalArgumentException("修订检查点版本与失败运行头不匹配，拒绝重放");
            }
            if (retainedRevisionId == null) {
                retainedRevisionId = existingRev.revisionId();
            }
        }

        TaskStage previousStage = checkpointRepository.readStageDb(
                mediaId, goalCheckpoint(key.goal(), resolvedMode, "stage"));
        AgentState existingDraft = checkpointRepository.readDb(
                mediaId, goalCheckpoint(key.goal(), resolvedMode, "criticState"), AgentState.class);
        TaskStage existingDraftStage = checkpointRepository.readStageDb(
                mediaId, goalCheckpoint(key.goal(), resolvedMode, "criticState"));
        ReplayRollback rollback = new ReplayRollback(
                current, existingDraft, existingDraftStage, existingRev, previousStage);

        if (AnalysisTaskMsg.REVISE_ANALYSIS.equals(action) && existingRev != null) {
            checkpointRepository.writeRow(
                    mediaId,
                    revisionCheckpoint(key.goal(), resolvedMode),
                    existingRev.applied() ? TaskStage.REVISION_APPLIED : TaskStage.REVISION_PENDING,
                    new RevisionCheckpoint(existingRev.plan(), existingRev.applied(), newMessageId, retainedRevisionId));
        }

        // 仅当草稿属于当前失败运行头且匹配当前权威上下文指纹时，才原子重绑 messageId。
        VideoContext currentContext = loadContextDb(mediaId);
        if (existingDraft != null && existingDraft.meta() != null && currentContext != null
                && Objects.equals(existingDraft.meta().messageId(), current.messageId())
                && Objects.equals(existingDraft.meta().revisionId(), current.revisionId())
                && Objects.equals(existingDraft.meta().contextVersion(), currentContext.fingerprint())) {
            AgentState rebound = new AgentState(
                    existingDraft.goal(),
                    existingDraft.plan(),
                    existingDraft.result(),
                    existingDraft.critique(),
                    existingDraft.round(),
                    existingDraft.decisions(),
                    existingDraft.segmentIndices(),
                    existingDraft.meta().withMessageId(newMessageId));
            checkpointRepository.writeRow(
                    mediaId,
                    goalCheckpoint(key.goal(), resolvedMode, "criticState"),
                    existingDraft.critique() == null ? TaskStage.EXECUTOR_COMPLETED : resolveCriticStage(existingDraft),
                    rebound);
        }

        AnalysisTaskMsg replayMsg = new AnalysisTaskMsg(
                mediaId, action, canonicalHash, key.goal(), resolvedMode.name(), newMessageId, retainedRevisionId);
        long nextGen = current.generation() + 1L;
        long nextSeq = current.seq() + 1L;
        AnalysisRunRecord next = new AnalysisRunRecord(
                action,
                newMessageId,
                retainedRevisionId,
                canonicalHash,
                nextGen,
                0L,
                nextSeq,
                Phase.QUEUED,
                TaskStage.MANUAL_REPLAY,
                0,
                0,
                replayMsg,
                retryAtEpochMs,
                current.toTerminalSnapshot(),
                null,
                null,
                null,
                current.completedMessageIds(),
                current.fulfilledRevisionIds(),
                null);
        checkpointRepository.writeRow(mediaId, runKeyName, TaskStage.MANUAL_REPLAY, next);
        checkpointRepository.writeRow(
                mediaId, goalCheckpoint(key.goal(), resolvedMode, "stage"), TaskStage.MANUAL_REPLAY, null);

        String gKey = goalKey(mediaId, key.goal(), resolvedMode);
        checkpointRepository.afterCommit(() -> {
            checkpointRepository.cacheCommitted(gKey, nextGen, Map.of("stage", TaskStage.MANUAL_REPLAY.name()), true);
            rememberGoalKey(mediaId, gKey);
        });
        return new ReplayReservation(next, replayMsg, rollback);
    }

    /** 确定性重放发送被拒且尚未被消费（fence == 0）时，完整还原重放前的修订行、草稿、阶段和失败运行头。 */
    @Transactional
    public boolean rollbackUnclaimedReplay(AnalysisTaskMsg replayMsg, ReplayRollback rollback) {
        if (replayMsg == null || !replayMsg.hasMessageId() || rollback == null || rollback.previousRun() == null) {
            return false;
        }
        AnalysisMode mode = AnalysisMode.fromNullable(replayMsg.getMode());
        RunKey key = RunKey.of(replayMsg.getMediaId(), replayMsg.getUserGoal(), mode);
        String runKeyName = runCheckpoint(key.goalDigest());
        AnalysisRunRecord current = checkpointRepository.lockRun(key.mediaId(), runKeyName, AnalysisRunRecord.class);
        if (current == null || !replayMsg.getMessageId().equals(current.messageId())
                || current.fence() > 0 || !current.isPending()) {
            return false;
        }
        AnalysisRunRecord prev = rollback.previousRun();
        if (rollback.previousRevision() != null) {
            checkpointRepository.writeRow(
                    key.mediaId(),
                    revisionCheckpoint(key.goal(), mode),
                    rollback.previousRevision().applied() ? TaskStage.REVISION_APPLIED : TaskStage.REVISION_PENDING,
                    rollback.previousRevision());
        }
        if (rollback.previousDraft() != null) {
            TaskStage draftStage = rollback.previousDraftStage() != null
                    ? rollback.previousDraftStage()
                    : (rollback.previousDraft().critique() == null
                    ? TaskStage.EXECUTOR_COMPLETED
                    : resolveCriticStage(rollback.previousDraft()));
            checkpointRepository.writeRow(
                    key.mediaId(),
                    goalCheckpoint(key.goal(), mode, "criticState"),
                    draftStage,
                    rollback.previousDraft());
        }
        TaskStage restoredStage = rollback.previousStage() != null ? rollback.previousStage() : prev.stage();
        if (restoredStage != null) {
            checkpointRepository.writeRow(
                    key.mediaId(),
                    goalCheckpoint(key.goal(), mode, "stage"),
                    restoredStage,
                    null);
        }
        long restoredGen = current.generation() + 1L;
        AnalysisRunRecord restoredRun = new AnalysisRunRecord(
                prev.action(),
                prev.messageId(),
                prev.revisionId(),
                prev.canonicalHash(),
                restoredGen,
                prev.fence(),
                current.seq() + 1L,
                prev.phase(),
                prev.stage(),
                prev.failures(),
                prev.recoveryCount(),
                null,
                null,
                prev.previousTerminal(),
                prev.failureLedgerId(),
                prev.errorCode(),
                prev.errorDetail(),
                current.completedMessageIds(),
                current.fulfilledRevisionIds(),
                prev.dlqPending());
        checkpointRepository.writeRow(key.mediaId(), runKeyName, restoredRun.stage(), restoredRun);
        String gKey = goalKey(key.mediaId(), key.goal(), mode);
        checkpointRepository.afterCommit(() -> {
            if (restoredStage != null) {
                checkpointRepository.cacheCommitted(gKey, restoredGen, Map.of("stage", restoredStage.name()), true);
            }
        });
        return true;
    }

    /** 扫描到期未终结的运行头（含恢复次数已达上限待转终态者）及待补发死信的运行头。 */
    public List<RecoverableRun> findDueRecoverableRuns(long nowEpochMs) {
        List<AgentCheckpointMapper.CheckpointRow> rows = checkpointRepository.findByKeyPrefix("run:");
        List<RecoverableRun> due = new ArrayList<>();
        for (AgentCheckpointMapper.CheckpointRow row : rows) {
            if (row.payload() == null || row.payload().isBlank()) continue;
            try {
                AnalysisRunRecord record = objectMapper.readValue(row.payload(), AnalysisRunRecord.class);
                boolean pendingRecovery = !record.isTerminal()
                        && record.dispatchPayload() != null
                        && record.retryAtEpochMs() != null
                        && record.retryAtEpochMs() <= nowEpochMs;
                boolean pendingDlq = record.phase() == Phase.DEAD_LETTERED
                        && record.isDlqPending()
                        && record.dispatchPayload() != null
                        && (record.retryAtEpochMs() == null || record.retryAtEpochMs() <= nowEpochMs);
                if (pendingRecovery || pendingDlq) {
                    due.add(new RecoverableRun(row.mediaId(), row.checkpointKey(), record));
                }
            } catch (Exception e) {
                log.warn("recoverable_run_deserialize_failed mediaId={} key={}", row.mediaId(), row.checkpointKey());
            }
        }
        return due;
    }

    /**
     * 当无人值守恢复重投耗尽（recoveryCount >= maxRecoveries）且仍未终结时，
     * 在行锁下原子转入可观测终态 FAILED 并落盘失败台账，解除任务永久卡死并允许重新提交或人工重放。
     */
    @Transactional
    public AnalysisRunRecord markRecoveryExhausted(Long mediaId,
                                                   String runCheckpointKey,
                                                   String expectedMessageId,
                                                   long expectedGeneration,
                                                   int maxRecoveries,
                                                   Supplier<Long> ledgerWriter) {
        AnalysisRunRecord current = checkpointRepository.lockRun(mediaId, runCheckpointKey, AnalysisRunRecord.class);
        if (current == null || current.isTerminal()
                || !Objects.equals(current.messageId(), expectedMessageId)
                || current.generation() != expectedGeneration
                || current.recoveryCount() < maxRecoveries) {
            return null;
        }
        Long ledgerId = ledgerWriter == null ? null : ledgerWriter.get();
        AnalysisRunRecord terminal = new AnalysisRunRecord(
                current.action(),
                current.messageId(),
                current.revisionId(),
                current.canonicalHash(),
                current.generation(),
                current.fence(),
                current.seq() + 1L,
                Phase.FAILED,
                TaskStage.FAILED,
                current.failures(),
                current.recoveryCount(),
                null,
                null,
                null,
                ledgerId,
                "DISPATCH_RECOVERY_EXHAUSTED",
                "unattended dispatch recovery exhausted after " + current.recoveryCount() + " attempts",
                AnalysisRunRecord.appendBounded(current.completedMessageIds(), current.messageId()),
                current.fulfilledRevisionIds(),
                null);
        checkpointRepository.writeRow(mediaId, runCheckpointKey, TaskStage.FAILED, terminal);
        AnalysisTaskMsg payload = current.dispatchPayload();
        if (payload != null) {
            AnalysisMode mode = AnalysisMode.fromNullable(payload.getMode());
            checkpointRepository.writeRow(
                    mediaId, goalCheckpoint(payload.getUserGoal(), mode, "stage"), TaskStage.FAILED, null);
            String gKey = goalKey(mediaId, payload.getUserGoal(), mode);
            checkpointRepository.afterCommit(() ->
                    checkpointRepository.cacheCommitted(gKey, current.generation(), Map.of("stage", TaskStage.FAILED.name()), false));
        }
        return terminal;
    }

    /** 在行锁下推进单次有界恢复计数并延期 retryAt；若已推进或超限返回 null。 */
    @Transactional
    public AnalysisTaskMsg claimRecoveryRedelivery(Long mediaId,
                                                   String runCheckpointKey,
                                                   String expectedMessageId,
                                                   long expectedGeneration,
                                                   long nowEpochMs,
                                                   long nextRetryAtEpochMs,
                                                   int maxRecoveries) {
        AnalysisRunRecord current = checkpointRepository.lockRun(mediaId, runCheckpointKey, AnalysisRunRecord.class);
        if (current == null || current.isTerminal()
                || !Objects.equals(current.messageId(), expectedMessageId)
                || current.generation() != expectedGeneration
                || current.dispatchPayload() == null
                || current.retryAtEpochMs() == null
                || current.retryAtEpochMs() > nowEpochMs
                || current.recoveryCount() >= maxRecoveries) {
            return null;
        }
        AnalysisRunRecord updated = new AnalysisRunRecord(
                current.action(),
                current.messageId(),
                current.revisionId(),
                current.canonicalHash(),
                current.generation(),
                current.fence(),
                current.seq() + 1L,
                current.phase(),
                current.stage(),
                current.failures(),
                current.recoveryCount() + 1,
                current.dispatchPayload(),
                nextRetryAtEpochMs,
                current.previousTerminal(),
                current.failureLedgerId(),
                current.errorCode(),
                current.errorDetail(),
                current.completedMessageIds(),
                current.fulfilledRevisionIds());
        checkpointRepository.writeRow(mediaId, runCheckpointKey, current.stage(), updated);
        return current.dispatchPayload();
    }

    public void saveFeedback(AgentFeedback feedback) {
        try {
            redisTemplate.opsForList().rightPush(
                    feedbackKey(feedback.mediaId()), objectMapper.writeValueAsString(feedback.normalized()));
            redisTemplate.opsForList().trim(feedbackKey(feedback.mediaId()), -MAX_FEEDBACK_SAMPLES, -1);
            redisTemplate.expire(feedbackKey(feedback.mediaId()), FEEDBACK_TTL);
        } catch (Exception e) {
            throw new IllegalStateException("保存 Agent 用户反馈失败", e);
        }
    }

    public List<AgentFeedback> loadFeedback(Long mediaId) {
        List<String> values = redisTemplate.opsForList().range(feedbackKey(mediaId), 0, -1);
        if (values == null) return List.of();
        return values.stream().map(value -> {
            try {
                return objectMapper.readValue(value, AgentFeedback.class);
            } catch (Exception e) {
                log.warn("agent_feedback_deserialize_failed mediaId={}", mediaId, e);
                return null;
            }
        }).filter(Objects::nonNull).toList();
    }

    public void saveFailure(Long mediaId, String goal, TaskStage failedStage, Exception error) {
        saveFailure(mediaId, goal, AnalysisMode.GENERAL, failedStage, error);
    }

    public void saveFailure(Long mediaId, String goal, AnalysisMode mode, TaskStage failedStage, Exception error) {
        String key = goalKey(mediaId, goal, mode);
        checkpointRepository.writeStage(
                mediaId, goalCheckpoint(goal, mode, "stage"), key, TaskStage.FAILED);
        if (redisTemplate != null) {
            redisTemplate.opsForHash().put(key, "failedStage", failedStage.name());
            redisTemplate.opsForHash().put(key, "errorType", error.getClass().getSimpleName());
            redisTemplate.expire(key, Duration.ofDays(7));
        }
        rememberGoalKey(mediaId, key);
    }

    public void deleteMedia(Long mediaId) {
        checkpointRepository.deleteByMediaId(mediaId);
        if (redisTemplate == null) return;
        try {
            Set<String> goalKeys = redisTemplate.opsForSet().members(goalIndexKey(mediaId));
            List<String> keys = new ArrayList<>();
            keys.add(checkpointKey(mediaId));
            keys.add(feedbackKey(mediaId));
            keys.add(goalIndexKey(mediaId));
            if (goalKeys != null) keys.addAll(goalKeys);
            redisTemplate.delete(keys);
        } catch (RuntimeException e) {
            log.warn("agent_checkpoint_cache_cleanup_failed mediaId={}", mediaId, e);
        }
    }

    private AnalysisRunRecord lockAndVerifyToken(RunToken token) {
        return lockAndVerifyWritableToken(token);
    }

    private AnalysisRunRecord lockAndVerifyWritableToken(RunToken token) {
        AnalysisRunRecord run = checkpointRepository.lockRun(
                token.mediaId(), runCheckpoint(token.goalDigest()), AnalysisRunRecord.class);
        verifyWritableToken(token, run);
        return run;
    }

    private void verifyToken(RunToken token, AnalysisRunRecord run) {
        if (run == null
                || !Objects.equals(token.messageId(), run.messageId())
                || !Objects.equals(token.revisionId(), run.revisionId())
                || token.generation() != run.generation()
                || token.fence() != run.fence()) {
            throw new StaleFenceException(
                    "过期围栏写入被拒绝: token=(" + token.messageId() + ",g=" + token.generation() + ",f=" + token.fence() + ")");
        }
    }

    private void verifyWritableToken(RunToken token, AnalysisRunRecord run) {
        verifyToken(token, run);
        if (run.isTerminal()) {
            throw new StaleFenceException(
                    "运行头已进入终态 " + run.phase() + "，拒绝降级或覆盖写入: messageId=" + token.messageId());
        }
    }

    private void verifyDraftIdentity(RunToken token, AgentState.DraftMeta meta) {
        if (meta == null
                || !Objects.equals(meta.messageId(), token.messageId())
                || !Objects.equals(meta.revisionId(), token.revisionId())) {
            throw new UnverifiedDraftException(
                    "草稿元信息与当前运行令牌身份不匹配: expected=" + token.messageId());
        }
    }

    private void verifyContextMatchesDb(Long mediaId, String expectedContextVersion) {
        if (expectedContextVersion == null || expectedContextVersion.isBlank()) {
            throw new UnverifiedDraftException("草稿缺少上下文快照指纹");
        }
        VideoContext current = loadContextDb(mediaId);
        if (current == null) {
            throw new ContextChangedException(expectedContextVersion, "ABSENT");
        }
        String actual = current.fingerprint();
        if (!expectedContextVersion.equals(actual)) {
            throw new ContextChangedException(expectedContextVersion, actual);
        }
    }

    private AnalysisRunRecord advanceRunStage(AnalysisRunRecord run, Phase phase, TaskStage stage) {
        return new AnalysisRunRecord(
                run.action(),
                run.messageId(),
                run.revisionId(),
                run.canonicalHash(),
                run.generation(),
                run.fence(),
                run.seq() + 1L,
                phase,
                stage,
                run.failures(),
                run.recoveryCount(),
                run.dispatchPayload(),
                run.retryAtEpochMs(),
                run.previousTerminal(),
                run.failureLedgerId(),
                run.errorCode(),
                run.errorDetail(),
                run.completedMessageIds(),
                run.fulfilledRevisionIds());
    }

    private TaskStage resolveCriticStage(AgentState state) {
        if (state.critique() != null && state.critique().passed()) return TaskStage.CRITIC_PASSED;
        if (!state.decisions().isEmpty() && !state.decisions().getLast().stopReason().isEmpty()) {
            return TaskStage.ANALYSIS_COMPLETED_WITH_WARNINGS;
        }
        return TaskStage.CRITIC_RETRY_REQUIRED;
    }

    private void rememberGoalKey(Long mediaId, String key) {
        if (redisTemplate == null) return;
        try {
            redisTemplate.opsForSet().add(goalIndexKey(mediaId), key);
            redisTemplate.expire(goalIndexKey(mediaId), Duration.ofDays(7));
        } catch (RuntimeException e) {
            log.warn("agent_checkpoint_index_write_failed mediaId={} key={}", mediaId, key, e);
        }
    }

    private String checkpointKey(Long mediaId) {
        return "agent:checkpoint:" + mediaId;
    }

    private String goalKey(Long mediaId, String goal, AnalysisMode mode) {
        return checkpointKey(mediaId) + ":goal:" + AnalysisTaskKeys.goalDigest(goal, mode);
    }

    private String feedbackKey(Long mediaId) {
        return "agent:feedback:" + mediaId;
    }

    private String revisionKey(Long mediaId, String goal, AnalysisMode mode) {
        return goalKey(mediaId, goal, mode) + ":revision";
    }

    private String revisionCheckpoint(String goal, AnalysisMode mode) {
        return "revision:" + AnalysisTaskKeys.goalDigest(goal, mode);
    }

    private String runCheckpoint(String goalDigest) {
        return "run:" + goalDigest;
    }

    private String traceCheckpoint(String goalDigest, String messageId) {
        return "trace:" + goalDigest + ":" + messageId;
    }

    private String goalIndexKey(Long mediaId) {
        return checkpointKey(mediaId) + ":goals";
    }

    private String mediaCheckpoint(String field) {
        return "media:" + field;
    }

    private String goalCheckpoint(String goal, AnalysisMode mode, String field) {
        return "goal:" + AnalysisTaskKeys.goalDigest(goal, mode) + ":" + field;
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    record RevisionCheckpoint(
            AgentState.AgentPlan plan,
            boolean applied,
            String messageId,
            String revisionId
    ) { }

    public record ReserveResult(boolean accepted, AnalysisRunRecord run) { }

    public enum ClaimKind {
        CLAIMED,
        DUPLICATE_COMPLETED,
        DUPLICATE_SUPERSEDED,
        LEGACY_ORPHAN_QUARANTINED
    }

    public record ClaimResult(
            ClaimKind kind,
            RunToken token,
            AnalysisRunRecord run,
            boolean appliedFreshRevision
    ) { }

    public record ResumeSnapshot(
            AnalysisRunRecord run,
            VideoContext context,
            AgentState.AgentPlan plan,
            AgentState criticState,
            AgentState result
    ) { }

    public record StatusSnapshot(
            AnalysisRunRecord run,
            AgentState result,
            TaskStage stage,
            boolean pendingRevision
    ) { }

    public record ReplayRollback(
            AnalysisRunRecord previousRun,
            AgentState previousDraft,
            TaskStage previousDraftStage,
            RevisionCheckpoint previousRevision,
            TaskStage previousStage
    ) { }

    public record ReplayReservation(
            AnalysisRunRecord run,
            AnalysisTaskMsg msg,
            ReplayRollback rollback
    ) {
        public ReplayReservation(AnalysisRunRecord run, AnalysisTaskMsg msg) {
            this(run, msg, null);
        }
    }

    public record RecoverableRun(Long mediaId, String runCheckpointKey, AnalysisRunRecord run) { }

    public static class StaleFenceException extends IllegalStateException {
        public StaleFenceException(String message) {
            super(message);
        }
    }

    public static class CriticCasException extends IllegalStateException {
        public CriticCasException(String message) {
            super(message);
        }
    }

    public static class ContextChangedException extends IllegalStateException {
        private final String expectedVersion;
        private final String actualVersion;

        public ContextChangedException(String expectedVersion, String actualVersion) {
            super("视频上下文快照已变化: expected=" + expectedVersion + " actual=" + actualVersion);
            this.expectedVersion = expectedVersion;
            this.actualVersion = actualVersion;
        }

        public String expectedVersion() { return expectedVersion; }
        public String actualVersion() { return actualVersion; }
    }

    public static class UnverifiedDraftException extends IllegalStateException {
        public UnverifiedDraftException(String message) {
            super(message);
        }
    }
}
