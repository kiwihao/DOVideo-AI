package com.example.server.utils;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * 基于 Redis Lua 的原子 compare-delete / compare-expire / 版本化哈希写回工具，
 * 避免过期消费者误删或误续期新代际的键，并防止冷缓存回填与新代际提交交错写脏。
 * 若运行在无脚本支持的单测 Mock 环境下，自动回退到进程内同步比对操作。
 */
public final class RedisCompareOps {

    private static final Object FALLBACK_MONITOR = new Object();

    private static final DefaultRedisScript<Long> COMPARE_DELETE_SCRIPT = new DefaultRedisScript<>(
            "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end",
            Long.class);

    private static final DefaultRedisScript<Long> COMPARE_EXPIRE_SCRIPT = new DefaultRedisScript<>(
            "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('pexpire', KEYS[1], ARGV[2]) else return 0 end",
            Long.class);

    /**
     * 原子提交版本化哈希：
     * ARGV[1]=genField, ARGV[2]=generation(空串表示无代际), ARGV[3]=clearFirst('1'/'0'),
     * ARGV[4]=ttlMs, ARGV[5..]=field,value 交替对。
     * 若当前哈希已存在更高代际（cur > generation）则拒绝覆盖；clearFirst='1' 与重设 __gen 在同一脚本内原子完成。
     */
    private static final DefaultRedisScript<Long> COMPARE_COMMIT_HASH_SCRIPT = new DefaultRedisScript<>(
            "local genField = ARGV[1]\n"
                    + "local genStr = ARGV[2]\n"
                    + "local clearFirst = ARGV[3]\n"
                    + "local ttlMs = tonumber(ARGV[4])\n"
                    + "if genStr ~= '' then\n"
                    + "  local cur = redis.call('hget', KEYS[1], genField)\n"
                    + "  if cur ~= false and tonumber(cur) ~= nil and tonumber(cur) > tonumber(genStr) then\n"
                    + "    return 0\n"
                    + "  end\n"
                    + "end\n"
                    + "if clearFirst == '1' then\n"
                    + "  redis.call('del', KEYS[1])\n"
                    + "end\n"
                    + "if genStr ~= '' then\n"
                    + "  redis.call('hset', KEYS[1], genField, genStr)\n"
                    + "end\n"
                    + "for i = 5, #ARGV, 2 do\n"
                    + "  redis.call('hset', KEYS[1], ARGV[i], ARGV[i + 1])\n"
                    + "end\n"
                    + "if ttlMs ~= nil and ttlMs > 0 then\n"
                    + "  redis.call('pexpire', KEYS[1], ttlMs)\n"
                    + "end\n"
                    + "return 1",
            Long.class);

    /**
     * 原子回填单个字段：
     * ARGV[1]=genField, ARGV[2]=expectedGeneration(空串表示读前缓存冷未命中), ARGV[3]=field, ARGV[4]=value, ARGV[5]=ttlMs。
     * - 冷未命中（expectedGeneration=''）：仅当当前仍无 __gen 时允许写入；一旦新代际已写入任何 __gen 则拒绝覆盖。
     * - 有观察代际（expectedGeneration='G'）：仅当当前 __gen 精确等于 G 时允许写入，避免跨代回填旧值。
     */
    private static final DefaultRedisScript<Long> COMPARE_FILL_HASH_FIELD_SCRIPT = new DefaultRedisScript<>(
            "local genField = ARGV[1]\n"
                    + "local expected = ARGV[2]\n"
                    + "local cur = redis.call('hget', KEYS[1], genField)\n"
                    + "if expected == '' then\n"
                    + "  if cur ~= false then return 0 end\n"
                    + "else\n"
                    + "  if cur == false or tonumber(cur) ~= tonumber(expected) then return 0 end\n"
                    + "end\n"
                    + "redis.call('hset', KEYS[1], ARGV[3], ARGV[4])\n"
                    + "local ttlMs = tonumber(ARGV[5])\n"
                    + "if ttlMs ~= nil and ttlMs > 0 then\n"
                    + "  redis.call('pexpire', KEYS[1], ttlMs)\n"
                    + "end\n"
                    + "return 1",
            Long.class);

    private RedisCompareOps() {
    }

    public static boolean compareDelete(StringRedisTemplate redisTemplate, String key, String expectedValue) {
        if (redisTemplate == null || key == null || expectedValue == null) return false;
        Long scriptResult = redisTemplate.execute(COMPARE_DELETE_SCRIPT, List.of(key), expectedValue);
        if (scriptResult != null) {
            return scriptResult > 0;
        }
        synchronized (FALLBACK_MONITOR) {
            String current = redisTemplate.opsForValue() == null ? null : redisTemplate.opsForValue().get(key);
            if (expectedValue.equals(current)) {
                return Boolean.TRUE.equals(redisTemplate.delete(key));
            }
            return false;
        }
    }

    public static boolean compareExpire(StringRedisTemplate redisTemplate,
                                        String key,
                                        String expectedValue,
                                        Duration ttl) {
        if (redisTemplate == null || key == null || expectedValue == null || ttl == null) return false;
        Long scriptResult = redisTemplate.execute(
                COMPARE_EXPIRE_SCRIPT, List.of(key), expectedValue, String.valueOf(ttl.toMillis()));
        if (scriptResult != null) {
            return scriptResult > 0;
        }
        synchronized (FALLBACK_MONITOR) {
            String current = redisTemplate.opsForValue() == null ? null : redisTemplate.opsForValue().get(key);
            if (expectedValue.equals(current)) {
                return Boolean.TRUE.equals(redisTemplate.expire(key, ttl));
            }
            return false;
        }
    }

    public static boolean compareAndCommitHash(StringRedisTemplate redisTemplate,
                                               String key,
                                               String genField,
                                               Long generation,
                                               Map<String, String> fields,
                                               boolean clearFirst,
                                               Duration ttl) {
        if (redisTemplate == null || key == null || genField == null) return false;
        List<String> args = new ArrayList<>();
        args.add(genField);
        args.add(generation == null ? "" : String.valueOf(generation));
        args.add(clearFirst ? "1" : "0");
        args.add(ttl == null ? "0" : String.valueOf(ttl.toMillis()));
        if (fields != null) {
            for (Map.Entry<String, String> entry : fields.entrySet()) {
                if (entry.getKey() != null && entry.getValue() != null) {
                    args.add(entry.getKey());
                    args.add(entry.getValue());
                }
            }
        }
        Long scriptResult = redisTemplate.execute(COMPARE_COMMIT_HASH_SCRIPT, List.of(key), args.toArray());
        if (scriptResult != null) {
            return scriptResult > 0;
        }
        synchronized (FALLBACK_MONITOR) {
            if (generation != null) {
                Long current = parseLong(redisTemplate.opsForHash().get(key, genField));
                if (current != null && current > generation) {
                    return false;
                }
            }
            if (clearFirst) {
                redisTemplate.delete(key);
            }
            if (generation != null) {
                redisTemplate.opsForHash().put(key, genField, String.valueOf(generation));
            }
            if (fields != null) {
                for (Map.Entry<String, String> entry : fields.entrySet()) {
                    if (entry.getKey() != null && entry.getValue() != null) {
                        redisTemplate.opsForHash().put(key, entry.getKey(), entry.getValue());
                    }
                }
            }
            if (ttl != null && (generation != null || (fields != null && !fields.isEmpty()))) {
                redisTemplate.expire(key, ttl);
            }
            return true;
        }
    }

    public static boolean compareAndFillHashField(StringRedisTemplate redisTemplate,
                                                  String key,
                                                  String genField,
                                                  Long expectedGeneration,
                                                  String field,
                                                  String value,
                                                  Duration ttl) {
        if (redisTemplate == null || key == null || genField == null || field == null || value == null) return false;
        String expected = expectedGeneration == null ? "" : String.valueOf(expectedGeneration);
        String ttlMs = ttl == null ? "0" : String.valueOf(ttl.toMillis());
        Long scriptResult = redisTemplate.execute(
                COMPARE_FILL_HASH_FIELD_SCRIPT, List.of(key), genField, expected, field, value, ttlMs);
        if (scriptResult != null) {
            return scriptResult > 0;
        }
        synchronized (FALLBACK_MONITOR) {
            Long current = parseLong(redisTemplate.opsForHash().get(key, genField));
            if (expectedGeneration == null) {
                if (current != null) return false;
            } else {
                if (current == null || !current.equals(expectedGeneration)) return false;
            }
            redisTemplate.opsForHash().put(key, field, value);
            if (ttl != null) {
                redisTemplate.expire(key, ttl);
            }
            return true;
        }
    }

    private static Long parseLong(Object raw) {
        if (raw == null) return null;
        try {
            return Long.valueOf(raw.toString());
        } catch (NumberFormatException ignored) {
            return null;
        }
    }
}
