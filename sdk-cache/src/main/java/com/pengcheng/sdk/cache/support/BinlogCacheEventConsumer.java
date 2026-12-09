package com.pengcheng.sdk.cache.support;

import com.pengcheng.sdk.cache.autoconfigure.CacheProperties;
import com.pengcheng.sdk.cache.model.CacheInvalidateEvent;
import com.pengcheng.sdk.cache.spi.CacheEventSource;
import com.pengcheng.sdk.cache.spi.CacheKeyGenerator;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Duration;
import java.util.Set;

/**
 * binlog 事件驱动的缓存失效消费者。
 *
 * <p>收到 canal.public.data 事件 → 生成 key → 删除 L2 + 广播失效 L1。
 * 用 Redis 记录每个 key 已处理的最大 binlogPos，丢弃乱序旧事件，
 * 防止"旧事件覆盖新缓存"（方案 §2.2 关键点 4）。</p>
 */
public class BinlogCacheEventConsumer implements CacheEventSource {

    static final String POS_KEY_PREFIX = "sdk:cache:binlogpos:";
    private static final Duration POS_TTL = Duration.ofDays(7);

    private final CacheKeyGenerator keyGenerator;
    private final StringRedisTemplate redis;
    private final DefaultPublicDataCache cache;
    private final Set<String> watchedTables;

    public BinlogCacheEventConsumer(CacheKeyGenerator keyGenerator, StringRedisTemplate redis,
                                    DefaultPublicDataCache cache, CacheProperties properties) {
        this.keyGenerator = keyGenerator;
        this.redis = redis;
        this.cache = cache;
        this.watchedTables = Set.copyOf(properties.getTables());
    }

    @Override
    public void consume(CacheInvalidateEvent event) {
        if (!watchedTables.contains(event.table())) {
            return;
        }
        String key = keyGenerator.key(event.table(), event.primaryKey());
        String posKey = POS_KEY_PREFIX + key;
        String current = redis.opsForValue().get(posKey);
        if (current != null && Long.parseLong(current) >= event.binlogPos()) {
            return; // 旧事件，丢弃
        }
        cache.invalidate(key);
        redis.opsForValue().set(posKey, String.valueOf(event.binlogPos()), POS_TTL);
    }
}
