package com.pengcheng.sdk.cache;

import com.pengcheng.sdk.cache.model.CacheInvalidateEvent;
import com.pengcheng.sdk.cache.spi.CacheKeyGenerator;
import com.pengcheng.sdk.cache.support.DefaultCacheKeyGenerator;
import com.pengcheng.sdk.common.util.DurationUtil;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.*;

/** SDK3 纯逻辑测试：Key 生成 + 时长解析 + 事件模型，不依赖 Redis/Cafka。 */
class CacheLogicTest {

    @Test
    void keyGeneratorFormat() {
        CacheKeyGenerator gen = new DefaultCacheKeyGenerator();
        assertEquals("sdk:cache:public:t_shipping_template:1001",
                gen.key("t_shipping_template", 1001));
        assertEquals("sdk:cache:public:t_region:CN",
                new DefaultCacheKeyGenerator("sdk:cache:public").key("t_region", "CN"));
    }

    @Test
    void durationParsing() {
        assertEquals(Duration.ofSeconds(60), DurationUtil.parse("60s"));
        assertEquals(Duration.ofMinutes(5), DurationUtil.parse("5m"));
        assertEquals(Duration.ofDays(7), DurationUtil.parse("7d"));
        assertEquals(Duration.ofMillis(500), DurationUtil.parse("500ms"));
        assertEquals(Duration.ofHours(2), DurationUtil.parse("2H"));
        assertThrows(IllegalArgumentException.class, () -> DurationUtil.parse("abc"));
        assertThrows(IllegalArgumentException.class, () -> DurationUtil.parse(null));
    }

    @Test
    void invalidateEventCarriesBinlogPos() {
        CacheInvalidateEvent e = new CacheInvalidateEvent("t_coupon_rule", 88L, 12345L, "UPDATE");
        assertEquals("t_coupon_rule", e.table());
        assertEquals(88L, e.primaryKey());
        assertEquals(12345L, e.binlogPos());
        assertEquals("UPDATE", e.operation());
    }
}
