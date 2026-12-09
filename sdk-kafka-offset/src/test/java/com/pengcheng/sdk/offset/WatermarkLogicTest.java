package com.pengcheng.sdk.offset;

import com.pengcheng.sdk.offset.model.ProgressSnapshot;
import com.pengcheng.sdk.offset.support.ConfigurableAccountPeriod;
import com.pengcheng.sdk.offset.support.MaxPullCursorWatermarkPolicy;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/** 纯逻辑测试：不依赖 Kafka / Redis，验证水位线与账期算法。 */
class WatermarkLogicTest {

    private ProgressSnapshot snapshot(Map<String, Long> pull, Map<String, Long> done) {
        long safe = done.values().stream().mapToLong(Long::longValue).min().orElse(-1L);
        long wm = pull.values().stream().mapToLong(Long::longValue).max().orElse(-1L);
        return new ProgressSnapshot("order.paid", 0, pull, done, safe, wm);
    }

    @Test
    void watermarkIsMaxPullAndSafeIsMinDone() {
        Map<String, Long> pull = new LinkedHashMap<>();
        pull.put("inventory-order-paid", 50L);
        pull.put("stats-order-paid", 10000L);
        pull.put("notify-order-paid", 800L);

        Map<String, Long> done = new LinkedHashMap<>();
        done.put("inventory-order-paid", 45L);
        done.put("stats-order-paid", 9980L);
        done.put("notify-order-paid", 790L);

        ProgressSnapshot s = snapshot(pull, done);
        assertEquals(10000L, s.watermark());
        assertEquals(45L, s.unifiedProgress());
        assertFalse(s.aligned());
        assertTrue(s.reachedWatermark("stats-order-paid"));
        assertFalse(s.reachedWatermark("inventory-order-paid"));
    }

    @Test
    void alignedWhenSafeCatchesUp() {
        Map<String, Long> pull = new LinkedHashMap<>();
        pull.put("g1", 100L);
        pull.put("g2", 100L);
        Map<String, Long> done = new LinkedHashMap<>();
        done.put("g1", 100L);
        done.put("g2", 100L);

        ProgressSnapshot s = snapshot(pull, done);
        assertTrue(s.aligned());
    }

    @Test
    void watermarkPolicyCalculatesAndDetectsLag() {
        MaxPullCursorWatermarkPolicy policy = new MaxPullCursorWatermarkPolicy();
        Map<String, Long> pull = new LinkedHashMap<>();
        pull.put("g1", 50L);
        pull.put("g2", 6000L);
        Map<String, Long> done = new LinkedHashMap<>();
        done.put("g1", 40L);
        done.put("g2", 5900L);
        ProgressSnapshot s = snapshot(pull, done);

        assertEquals(6000L, policy.calculate(s));
        assertTrue(policy.exceededMaxLag(s, 1000L));
        assertFalse(policy.exceededMaxLag(s, 10000L));
    }

    @Test
    void accountPeriodParsesDuration() {
        assertEquals(5 * 60 * 1000L, ConfigurableAccountPeriod.parseDuration("5m"));
        assertEquals(30 * 1000L, ConfigurableAccountPeriod.parseDuration("30s"));
        assertEquals(2 * 60 * 60 * 1000L, ConfigurableAccountPeriod.parseDuration("2h"));
        assertEquals(500L, ConfigurableAccountPeriod.parseDuration("500ms"));
        assertEquals(5 * 60 * 1000L, ConfigurableAccountPeriod.parseDuration("bad"));
    }

    @Test
    void accountPeriodWindowAndDailySettlement() {
        ZoneId shanghai = ZoneId.of("Asia/Shanghai");
        ConfigurableAccountPeriod period = new ConfigurableAccountPeriod("5m", shanghai);

        Instant midday = LocalTime.of(10, 7).atDate(java.time.LocalDate.of(2026, 12, 9))
                .atZone(shanghai).toInstant();
        assertFalse(period.isDailySettlement(midday));
        String id1 = period.currentPeriod(midday);
        String id2 = period.currentPeriod(midday.plusMillis(6 * 60 * 1000L));
        assertNotEquals(id1, id2, "5 分钟窗口后账期 ID 应变化");

        Instant midnight = LocalTime.of(0, 2).atDate(java.time.LocalDate.of(2026, 12, 9))
                .atZone(shanghai).toInstant();
        assertTrue(period.isDailySettlement(midnight));
        assertTrue(period.currentPeriod(midnight).startsWith("daily-"));
    }
}
