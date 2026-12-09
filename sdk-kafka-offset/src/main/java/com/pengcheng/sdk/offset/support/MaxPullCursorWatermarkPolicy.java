package com.pengcheng.sdk.offset.support;

import com.pengcheng.sdk.offset.model.ProgressSnapshot;
import com.pengcheng.sdk.offset.spi.WatermarkPolicy;

/**
 * 水位线策略：watermark = max(各组拉取游标)。
 *
 * <p>水位线代表当前账期的数据边界——最快的一组拉到哪里，账期边界就在哪里。
 * 快组到达边界后主动刹车，慢组继续追，直到安全进度追平水位线。</p>
 */
public class MaxPullCursorWatermarkPolicy implements WatermarkPolicy {

    @Override
    public long calculate(ProgressSnapshot snapshot) {
        return snapshot.pullCursors().values().stream()
                .mapToLong(Long::longValue)
                .max()
                .orElse(-1L);
    }

    @Override
    public boolean exceededMaxLag(ProgressSnapshot snapshot, long maxLag) {
        if (snapshot.unifiedProgress() < 0 || snapshot.watermark() < 0) {
            return false;
        }
        return snapshot.watermark() - snapshot.unifiedProgress() > maxLag;
    }
}
