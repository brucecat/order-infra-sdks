package com.pengcheng.sdk.message.support;

import com.pengcheng.sdk.message.spi.ConsumerIdempotencyGuard;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.time.Duration;
import java.util.List;

/**
 * 消费端两阶段幂等守卫（Redis）。
 *
 * <p>Key = {@code {prefix}:{topic}:{messageId}}，取一个 String 值表示状态：
 * <ul>
 *   <li>{@code PROCESSING}：短 TTL，占用中；TTL 到期自动重放（解决"设键后崩溃丢数据"）；</li>
 *   <li>{@code DONE}：长 TTL，已完成；重投直接跳过。</li>
 * </ul>
 *
 * <p>都用 Lua 原子脚本，避免"查后再设"的竞态：</p>
 * <pre>
 * acquire: 若 DONE → SKIP_DONE；若 PROCESSING → SKIP_IN_FLIGHT；否则 set PROCESSING EX ttl → PROCESS
 * markDone: 无条件 set DONE EX ttl（覆盖 PROCESSING）
 * release:  仅当值为 PROCESSING 时删除（避免误删已 DONE 的键）
 * </pre>
 */
public class RedisIdempotencyGuard implements ConsumerIdempotencyGuard {

    private static final String PROCESSING = "PROCESSING";
    private static final String DONE = "DONE";

    private static final DefaultRedisScript<Long> ACQUIRE = new DefaultRedisScript<>("""
            local v = redis.call('GET', KEYS[1])
            if v == 'DONE' then return 2 end
            if v == 'PROCESSING' then return 1 end
            redis.call('SET', KEYS[1], 'PROCESSING', 'EX', ARGV[1])
            return 0
            """, Long.class);

    private static final DefaultRedisScript<Long> RELEASE = new DefaultRedisScript<>("""
            if redis.call('GET', KEYS[1]) == 'PROCESSING' then
              return redis.call('DEL', KEYS[1])
            end
            return 0
            """, Long.class);

    private final StringRedisTemplate redis;
    private final String prefix;

    public RedisIdempotencyGuard(StringRedisTemplate redis, String prefix) {
        this.redis = redis;
        this.prefix = prefix;
    }

    private String key(String topic, String messageId) {
        return prefix + ":" + topic + ":" + messageId;
    }

    @Override
    public Decision acquire(String topic, String messageId, Duration processingTtl) {
        Long r = redis.execute(ACQUIRE, List.of(key(topic, messageId)),
                String.valueOf(Math.max(1, processingTtl.toSeconds())));
        return switch (r == null ? 1 : r.intValue()) {
            case 0 -> Decision.PROCESS;
            case 2 -> Decision.SKIP_DONE;
            default -> Decision.SKIP_IN_FLIGHT;
        };
    }

    @Override
    public void markDone(String topic, String messageId, Duration doneTtl) {
        redis.opsForValue().set(key(topic, messageId), DONE,
                Math.max(1, doneTtl.toSeconds()), java.util.concurrent.TimeUnit.SECONDS);
    }

    @Override
    public void release(String topic, String messageId) {
        redis.execute(RELEASE, List.of(key(topic, messageId)));
    }
}
