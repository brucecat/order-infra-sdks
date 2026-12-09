package com.pengcheng.sdk.offset.spi;

import com.pengcheng.sdk.offset.model.ProgressSnapshot;

/**
 * 【扩展点】水位线策略。
 *
 * <p>默认实现（Stage 1）：{@code MaxPullCursorWatermarkPolicy} —— 水位线取各组拉取游标最大值，
 * 并对最大领先量做校验，防止某组异常狂奔导致其他组长期追不上。</p>
 */
public interface WatermarkPolicy {

    /**
     * 计算当前账期的水位线。
     */
    long calculate(ProgressSnapshot snapshot);

    /**
     * 水位线领先统一进度是否超过阈值（超过则告警）。
     */
    boolean exceededMaxLag(ProgressSnapshot snapshot, long maxLag);
}
