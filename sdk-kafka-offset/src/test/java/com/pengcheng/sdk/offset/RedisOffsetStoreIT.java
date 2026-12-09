package com.pengcheng.sdk.offset;

import com.pengcheng.sdk.offset.model.ProgressSnapshot;
import com.pengcheng.sdk.offset.store.RedisOffsetStore;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 连接真实 Redis 的集成测试。
 *
 * <p>默认读取环境变量 REDIS_HOST / REDIS_PORT，未配置时跳过（保证纯逻辑测试可离线运行）。
 * 测试用随机 topic 前缀避免污染已有进度数据。</p>
 */
class RedisOffsetStoreIT {

    private StringRedisTemplate redis;
    private RedisOffsetStore store;
    private String topic;

    @BeforeEach
    void setUp() {
        String host = System.getenv("REDIS_HOST");
        Assumptions.assumeTrue(host != null && !host.isBlank(), "REDIS_HOST 未配置，跳过集成测试");
        int port = Integer.parseInt(System.getenv().getOrDefault("REDIS_PORT", "6379"));

        LettuceConnectionFactory factory = new LettuceConnectionFactory(new RedisStandaloneConfiguration(host, port));
        factory.afterPropertiesSet();
        redis = new StringRedisTemplate(factory);
        topic = "it-" + UUID.randomUUID().toString().substring(0, 8);
        store = new RedisOffsetStore(redis, "sdk:offset:it", List.of("g-slow", "g-fast"));
    }

    @Test
    void unifiedProgressIsMinDoneAndWatermarkIsMaxPull() {
        store.updatePullCursor(topic, 0, "g-slow", 50);
        assertEquals(50, store.loadPullCursor(topic, 0, "g-slow"));
        assertEquals(50, store.loadWatermark(topic, 0));

        store.updatePullCursor(topic, 0, "g-fast", 10000);
        assertEquals(10000, store.loadWatermark(topic, 0));

        store.updateProcessedCursor(topic, 0, "g-fast", 9990);
        assertEquals(-1, store.loadUnifiedProgress(topic, 0), "只有一个组上报 done 时 safe 不应推进");

        store.updateProcessedCursor(topic, 0, "g-slow", 45);
        assertEquals(45, store.loadUnifiedProgress(topic, 0), "safe 应等于 min(done)=45");

        ProgressSnapshot s = store.snapshot(topic, 0);
        assertEquals(10000, s.watermark());
        assertEquals(45, s.unifiedProgress());
        assertFalse(s.aligned());
    }

    @Test
    void checkpointRoundTrip() {
        String period = "it-period-" + UUID.randomUUID();
        assertEquals(-1, store.loadCheckpoint(period));
        store.markCheckpoint(period, 12345);
        assertEquals(12345, store.loadCheckpoint(period));
    }

    @Test
    void alignedWhenAllGroupsDone() {
        store.updatePullCursor(topic, 1, "g-slow", 100);
        store.updatePullCursor(topic, 1, "g-fast", 100);
        store.updateProcessedCursor(topic, 1, "g-slow", 100);
        store.updateProcessedCursor(topic, 1, "g-fast", 100);
        ProgressSnapshot s = store.snapshot(topic, 1);
        assertTrue(s.aligned());
    }
}
