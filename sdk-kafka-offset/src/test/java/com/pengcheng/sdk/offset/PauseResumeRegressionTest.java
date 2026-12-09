package com.pengcheng.sdk.offset;

import com.pengcheng.sdk.offset.engine.OffsetManagedConsumer;
import com.pengcheng.sdk.offset.model.ProgressSnapshot;
import com.pengcheng.sdk.offset.spi.OffsetStore;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 回归测试：快组在 watermark 边界暂停后，若慢组继续推进抬高 watermark，
 * 快组必须能恢复拉取，否则会永久卡死（safe 永远追不上 watermark）。
 *
 * <p>本测试验证 {@link ProgressSnapshot#reachedWatermark(String)} 的判定语义，
 * 它是引擎 pause/resume 决策的核心依据。</p>
 */
class PauseResumeRegressionTest {

    private ProgressSnapshot snapshot(long slowPull, long fastPull, long slowDone, long fastDone) {
        Map<String, Long> pull = new LinkedHashMap<>();
        pull.put("slow", slowPull);
        pull.put("fast", fastPull);
        Map<String, Long> done = new LinkedHashMap<>();
        done.put("slow", slowDone);
        done.put("fast", fastDone);
        long safe = Math.min(slowDone, fastDone);
        long wm = Math.max(slowPull, fastPull);
        return new ProgressSnapshot("order.paid", 0, pull, done, safe, wm);
    }

    @Test
    void fastGroupPausesAtWatermarkBoundary() {
        // 快组 pull=10000=watermark，safe=45 未追平 → 快组应暂停
        ProgressSnapshot s = snapshot(50, 10000, 45, 9990);
        assertTrue(s.reachedWatermark("fast"), "快组到达边界，应暂停");
        assertFalse(s.reachedWatermark("slow"), "慢组未到边界，应继续拉");
        assertFalse(s.aligned());
    }

    @Test
    void pausedFastGroupResumesWhenWatermarkMovesAhead() {
        // 死锁场景：快组此前在 10000 暂停，但慢组继续拉到 12000 抬高了 watermark。
        // 此时快组 pull=10000 < watermark=12000，reachedWatermark=false，
        // 引擎据此进入 resume 分支 → 快组恢复拉取，避免永久卡死。
        ProgressSnapshot s = snapshot(12000, 10000, 11000, 10000);
        assertFalse(s.reachedWatermark("fast"), "快组落后于新水位线，不应再暂停");
        assertTrue(s.watermark() > 10000, "watermark 已被慢组抬高");
        assertFalse(s.aligned(), "safe=10000 < watermark=12000，仍需继续处理");

        // 引擎决策：!aligned && !reachedWatermark → resume（见 evaluateBoundary else 分支）
        boolean shouldResume = !s.aligned() && !s.reachedWatermark("fast");
        assertTrue(shouldResume, "必须恢复快组拉取，否则死锁");
    }

    @Test
    void allGroupsResumeWhenAligned() {
        ProgressSnapshot s = snapshot(100, 100, 100, 100);
        assertTrue(s.aligned(), "safe 追平 watermark，全部恢复并打 checkpoint");
    }

    @Test
    void noDataDoesNotPauseAnyGroup() {
        ProgressSnapshot s = snapshot(OffsetStore.UNKNOWN_OFFSET, OffsetStore.UNKNOWN_OFFSET,
                OffsetStore.UNKNOWN_OFFSET, OffsetStore.UNKNOWN_OFFSET);
        assertTrue(s.watermark() < 0, "无消息时 watermark=-1，引擎跳过启停判定");
    }
}
