package com.example.server.repository;

import com.example.server.dto.TaskStage;
import com.example.server.mapper.AgentCheckpointMapper;
import com.example.server.utils.RedisCompareOps;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/** MySQL 保存恢复真源，Redis 只承担热数据读取。 */
@Repository
public class AgentCheckpointRepository {

    private static final Logger log = LoggerFactory.getLogger(AgentCheckpointRepository.class);
    private static final Duration CACHE_TTL = Duration.ofDays(7);
    private static final String GENERATION_FIELD = "_generation";

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;
    private final AgentCheckpointMapper checkpointMapper;

    public AgentCheckpointRepository(StringRedisTemplate redisTemplate,
                                     ObjectMapper objectMapper,
                                     AgentCheckpointMapper checkpointMapper) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
        this.checkpointMapper = checkpointMapper;
    }

    public <T> T read(Long mediaId,
                      String checkpointName,
                      String redisKey,
                      String field,
                      Class<T> type) {
        return read(mediaId, checkpointName, redisKey, field,
                value -> objectMapper.readValue(value, type));
    }

    public <T> T read(Long mediaId,
                      String checkpointName,
                      String redisKey,
                      String field,
                      TypeReference<T> type) {
        return read(mediaId, checkpointName, redisKey, field,
                value -> objectMapper.readValue(value, type));
    }

    /** 直接读取 MySQL 真源，绕过 Redis 缓存（用于恢复、状态快照、幂等与 CAS 校验）。 */
    public <T> T readDb(Long mediaId, String checkpointName, Class<T> type) {
        return readDb(mediaId, checkpointName, value -> objectMapper.readValue(value, type));
    }

    public <T> T readDb(Long mediaId, String checkpointName, TypeReference<T> type) {
        return readDb(mediaId, checkpointName, value -> objectMapper.readValue(value, type));
    }

    public TaskStage readStageDb(Long mediaId, String checkpointName) {
        return TaskStage.from(checkpointMapper.findStage(mediaId, checkpointName));
    }

    /**
     * 通过 INSERT IGNORE + SELECT FOR UPDATE 获取指定检查点行锁，保证同键写操作严格串行化。
     * 必须在活跃事务中调用。
     */
    public String lockRow(Long mediaId, String checkpointName) {
        checkpointMapper.insertIfAbsent(mediaId, checkpointName, "NOT_STARTED", null);
        return checkpointMapper.findPayloadForUpdate(mediaId, checkpointName);
    }

    /**
     * 通过 INSERT IGNORE + SELECT FOR UPDATE 获取运行头行锁，保证同任务键 K 严格串行化。
     * 必须在活跃事务中调用。
     */
    public <T> T lockRun(Long mediaId, String runCheckpointName, Class<T> type) {
        String payload = lockRow(mediaId, runCheckpointName);
        if (payload == null || payload.isBlank()) return null;
        try {
            return objectMapper.readValue(payload, type);
        } catch (Exception e) {
            throw new IllegalStateException("读取并锁定 Agent Run 失败: " + runCheckpointName, e);
        }
    }

    public List<AgentCheckpointMapper.CheckpointRow> findByKeyPrefix(String prefix) {
        List<AgentCheckpointMapper.CheckpointRow> rows = checkpointMapper.findByKeyPrefix(prefix);
        return rows == null ? List.of() : rows;
    }

    public TaskStage readStage(Long mediaId, String checkpointName, String redisKey) {
        Long observedGeneration = readCachedGeneration(redisKey);
        if (redisTemplate != null) {
            try {
                Object cached = redisTemplate.opsForHash().get(redisKey, "stage");
                if (cached != null) {
                    TaskStage stage = TaskStage.from(cached.toString());
                    if (stage != null) return stage;
                    redisTemplate.opsForHash().delete(redisKey, "stage");
                }
            } catch (RuntimeException e) {
                log.warn("agent_checkpoint_stage_cache_read_failed mediaId={}", mediaId, e);
            }
        }
        String persisted = checkpointMapper.findStage(mediaId, checkpointName);
        if (persisted != null) cacheFieldOnly(redisKey, "stage", persisted, observedGeneration);
        return TaskStage.from(persisted);
    }

    /** 仅在调用方事务内写入 MySQL 行，不提前污染 Redis。 */
    public String writeRow(Long mediaId, String checkpointName, TaskStage stage, Object value) {
        try {
            String payload = value == null ? null : objectMapper.writeValueAsString(value);
            checkpointMapper.upsert(mediaId, checkpointName, stage.name(), payload);
            return payload;
        } catch (Exception e) {
            throw new IllegalStateException("保存 Agent Checkpoint 行失败: " + checkpointName, e);
        }
    }

    public void deleteRow(Long mediaId, String checkpointName) {
        checkpointMapper.delete(mediaId, checkpointName);
    }

    @Transactional
    public void write(Long mediaId,
                      String checkpointName,
                      String stageCheckpointName,
                      String redisKey,
                      String field,
                      TaskStage stage,
                      Object value) {
        try {
            String payload = objectMapper.writeValueAsString(value);
            // 数据库是恢复真源，缓存失效只影响速度，不影响用户继续任务。
            checkpointMapper.upsert(mediaId, checkpointName, stage.name(), payload);
            checkpointMapper.upsert(mediaId, stageCheckpointName, stage.name(), null);
            afterCommit(() -> cacheFieldAndStage(redisKey, field, payload, stage.name(), null));
        } catch (Exception e) {
            throw new IllegalStateException("保存 Agent Checkpoint 失败", e);
        }
    }

    @Transactional
    public void writeStandalone(Long mediaId,
                                String checkpointName,
                                String redisKey,
                                String field,
                                TaskStage stage,
                                Object value) {
        try {
            String payload = objectMapper.writeValueAsString(value);
            checkpointMapper.upsert(mediaId, checkpointName, stage.name(), payload);
            afterCommit(() -> cacheFieldOnly(redisKey, field, payload, null));
        } catch (Exception e) {
            throw new IllegalStateException("保存 Agent Checkpoint 失败", e);
        }
    }

    public void writeStage(Long mediaId,
                           String checkpointName,
                           String redisKey,
                           TaskStage stage) {
        checkpointMapper.upsert(mediaId, checkpointName, stage.name(), null);
        afterCommit(() -> cacheStage(redisKey, stage.name()));
    }

    public void deleteByPrefix(Long mediaId, String checkpointPrefix) {
        checkpointMapper.deleteByPrefix(mediaId, checkpointPrefix);
    }

    @Transactional
    public void delete(Long mediaId, String checkpointName, String redisKey) {
        checkpointMapper.delete(mediaId, checkpointName);
        afterCommit(() -> deleteCacheKey(redisKey));
    }

    public void deleteByMediaId(Long mediaId) {
        checkpointMapper.deleteByMediaId(mediaId);
    }

    /**
     * 在事务提交后通过原子 Lua（或单测同步回退）刷新 Redis 缓存：
     * 校验当前缓存代际不高于本次提交代际，clearFirst 与重设 _generation 在同一原子操作内完成，
     * 彻底阻断冷缓存回填与新代际提交的交错脏写。
     */
    public boolean cacheCommitted(String redisKey,
                                  Long generation,
                                  Map<String, String> fields,
                                  boolean clearFirst) {
        if (redisTemplate == null || redisKey == null) return false;
        try {
            return RedisCompareOps.compareAndCommitHash(
                    redisTemplate, redisKey, GENERATION_FIELD, generation, fields, clearFirst, CACHE_TTL);
        } catch (RuntimeException e) {
            log.warn("agent_checkpoint_committed_cache_write_failed key={} errorType={}",
                    redisKey, e.getClass().getSimpleName());
            return false;
        }
    }

    public void deleteCacheKey(String redisKey) {
        if (redisTemplate == null || redisKey == null) return;
        try {
            redisTemplate.delete(redisKey);
        } catch (RuntimeException e) {
            log.warn("agent_checkpoint_cache_delete_failed key={}", redisKey, e);
        }
    }

    public boolean cacheFieldIfFresh(String redisKey, String field, String payload, Long expectedGeneration) {
        return cacheFieldOnly(redisKey, field, payload, expectedGeneration);
    }

    public void afterCommit(Runnable action) {
        if (action == null) return;
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            action.run();
            return;
        }
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                action.run();
            }
        });
    }

    private <T> T read(Long mediaId,
                       String checkpointName,
                       String redisKey,
                       String field,
                       JsonReader<T> reader) {
        Long observedGeneration = readCachedGeneration(redisKey);
        if (redisTemplate != null) {
            try {
                Object cached = redisTemplate.opsForHash().get(redisKey, field);
                if (cached != null) return reader.read(cached.toString());
            } catch (Exception e) {
                log.warn("agent_checkpoint_cache_read_failed key={} field={} errorType={}",
                        redisKey, field, e.getClass().getSimpleName());
                evictField(redisKey, field, e);
            }
        }
        try {
            String payload = checkpointMapper.findPayload(mediaId, checkpointName);
            if (payload == null) return null;
            T value = reader.read(payload);
            // 缓存未命中只回填本次请求的字段，严禁把该行历史 stage 覆盖到共享的 "stage" 字段上。
            cacheFieldOnly(redisKey, field, payload, observedGeneration);
            return value;
        } catch (Exception e) {
            throw new IllegalStateException("读取 Agent Checkpoint 失败: " + checkpointName, e);
        }
    }

    private <T> T readDb(Long mediaId, String checkpointName, JsonReader<T> reader) {
        try {
            String payload = checkpointMapper.findPayload(mediaId, checkpointName);
            if (payload == null) return null;
            return reader.read(payload);
        } catch (Exception e) {
            throw new IllegalStateException("读取 Agent Checkpoint 真源失败: " + checkpointName, e);
        }
    }

    private void cacheFieldAndStage(String key, String field, String payload, String stage, Long generation) {
        if (redisTemplate == null) return;
        try {
            Map<String, String> fields = new java.util.LinkedHashMap<>();
            if (payload != null) fields.put(field, payload);
            if (stage != null) fields.put("stage", stage);
            RedisCompareOps.compareAndCommitHash(
                    redisTemplate, key, GENERATION_FIELD, generation, fields, false, CACHE_TTL);
        } catch (RuntimeException e) {
            log.warn("agent_checkpoint_cache_write_failed key={} field={} errorType={}",
                    key, field, e.getClass().getSimpleName());
            evictFields(key, e, field, "stage");
        }
    }

    private boolean cacheFieldOnly(String key, String field, String payload, Long expectedGeneration) {
        if (redisTemplate == null) return false;
        try {
            return RedisCompareOps.compareAndFillHashField(
                    redisTemplate, key, GENERATION_FIELD, expectedGeneration, field, payload, CACHE_TTL);
        } catch (RuntimeException e) {
            log.warn("agent_checkpoint_cache_write_failed key={} field={} errorType={}",
                    key, field, e.getClass().getSimpleName());
            evictField(key, field, e);
            return false;
        }
    }

    private void cacheStage(String key, String stage) {
        if (redisTemplate == null) return;
        try {
            redisTemplate.opsForHash().put(key, "stage", stage);
            redisTemplate.expire(key, CACHE_TTL);
        } catch (RuntimeException e) {
            log.warn("agent_checkpoint_stage_cache_write_failed key={}", key, e);
            evictFields(key, e, "stage");
        }
    }

    private Long readCachedGeneration(String key) {
        if (redisTemplate == null || key == null) return null;
        try {
            Object raw = redisTemplate.opsForHash().get(key, GENERATION_FIELD);
            return raw == null ? null : Long.valueOf(raw.toString());
        } catch (Exception ignored) {
            return null;
        }
    }

    private boolean isGenerationFresh(String key, Long expectedGeneration) {
        if (expectedGeneration == null) return true;
        Long current = readCachedGeneration(key);
        return current == null || current <= expectedGeneration;
    }

    private void evictField(String key, String field, Exception originalError) {
        evictFields(key, originalError, field);
    }

    private void evictFields(String key, Exception originalError, String... fields) {
        if (redisTemplate == null) return;
        try {
            redisTemplate.opsForHash().delete(key, (Object[]) fields);
        } catch (RuntimeException cleanupError) {
            originalError.addSuppressed(cleanupError);
        }
    }

    @FunctionalInterface
    private interface JsonReader<T> {
        T read(String value) throws Exception;
    }
}
