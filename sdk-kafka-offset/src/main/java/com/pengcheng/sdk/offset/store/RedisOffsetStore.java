package com.pengcheng.sdk.offset.store;

import com.pengcheng.sdk.offset.model.ProgressSnapshot;
import com.pengcheng.sdk.offset.spi.OffsetStore;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Redis 实现的双层游标进度存储。
 *
 * <p>Key 结构（Hash 按 topic-partition 聚合各组游标，便于一次算 min/max）：</p>
 * <pre>
 * {prefix}:pull:{topic}:{partition}       Hash {group → 拉取游标}
 * {prefix}:done:{topic}:{partition}       Hash {group → 已处理进度}
 * {prefix}:safe:{topic}:{partition}       String 统一消费进度 = min(done)
 * {prefix}:watermark:{topic}:{partition}  String 水位线 = max(pull)
 * {prefix}:checkpoint:{period}            String 账期 checkpoint
 * </pre>
 *
 * <p>游标更新与 min/max 重算用 Lua 脚本保证原子性，避免多实例并发时读数撕裂。
 * safe 只有在<b>所有配置的消费者组</b>都上报过 done 后才推进，否则保持 -1。</p>
 */
public class RedisOffsetStore implements OffsetStore {

    private static final DefaultRedisScript<Long> UPDATE_PULL = new DefaultRedisScript<>("""
            redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
            local vals = redis.call('HVALS', KEYS[1])
            local m = -1
            for i = 1, #vals do
              local n = tonumber(vals[i])
              if n ~= nil and n > m then m = n end
            end
            redis.call('SET', KEYS[2], m)
            return m
            """, Long.class);

    private static final DefaultRedisScript<Long> UPDATE_DONE = new DefaultRedisScript<>("""
            redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
            local vals = redis.call('HVALS', KEYS[1])
            local expected = tonumber(ARGV[3])
            local min = -1
            if #vals >= expected then
              min = 9223372036854775807
              for i = 1, #vals do
                local n = tonumber(vals[i])
                if n ~= nil and n < min then min = n end
              end
              redis.call('SET', KEYS[2], min)
            else
              redis.call('SET', KEYS[2], -1)
            end
            return min
            """, Long.class);

    private final StringRedisTemplate redis;
    private final String prefix;
    private final List<String> groups;

    public RedisOffsetStore(StringRedisTemplate redis, String prefix, List<String> groups) {
        this.redis = redis;
        this.prefix = prefix;
        this.groups = List.copyOf(groups);
    }

    private String pullKey(String topic, int partition) { return prefix + ":pull:" + topic + ":" + partition; }
    private String doneKey(String topic, int partition) { return prefix + ":done:" + topic + ":" + partition; }
    private String safeKey(String topic, int partition) { return prefix + ":safe:" + topic + ":" + partition; }
    private String wmKey(String topic, int partition) { return prefix + ":watermark:" + topic + ":" + partition; }
    private String ckKey(String period) { return prefix + ":checkpoint:" + period; }

    @Override
    public long loadPullCursor(String topic, int partition, String group) {
        Object v = redis.opsForHash().get(pullKey(topic, partition), group);
        return v == null ? UNKNOWN_OFFSET : Long.parseLong(v.toString());
    }

    @Override
    public void updatePullCursor(String topic, int partition, String group, long offset) {
        redis.execute(UPDATE_PULL, List.of(pullKey(topic, partition), wmKey(topic, partition)),
                group, String.valueOf(offset));
    }

    @Override
    public void updateProcessedCursor(String topic, int partition, String group, long offset) {
        redis.execute(UPDATE_DONE, List.of(doneKey(topic, partition), safeKey(topic, partition)),
                group, String.valueOf(offset), String.valueOf(groups.size()));
    }

    @Override
    public long loadUnifiedProgress(String topic, int partition) {
        return getLong(safeKey(topic, partition));
    }

    @Override
    public long loadWatermark(String topic, int partition) {
        return getLong(wmKey(topic, partition));
    }

    private long getLong(String key) {
        String v = redis.opsForValue().get(key);
        return v == null ? UNKNOWN_OFFSET : Long.parseLong(v);
    }

    @Override
    public ProgressSnapshot snapshot(String topic, int partition) {
        Map<String, Long> pull = new LinkedHashMap<>();
        redis.opsForHash().entries(pullKey(topic, partition))
                .forEach((k, v) -> pull.put(k.toString(), Long.parseLong(v.toString())));
        Map<String, Long> done = new LinkedHashMap<>();
        redis.opsForHash().entries(doneKey(topic, partition))
                .forEach((k, v) -> done.put(k.toString(), Long.parseLong(v.toString())));
        return new ProgressSnapshot(topic, partition, pull, done,
                loadUnifiedProgress(topic, partition), loadWatermark(topic, partition));
    }

    @Override
    public void markCheckpoint(String period, long offset) {
        redis.opsForValue().set(ckKey(period), String.valueOf(offset));
    }

    @Override
    public long loadCheckpoint(String period) {
        return getLong(ckKey(period));
    }
}
