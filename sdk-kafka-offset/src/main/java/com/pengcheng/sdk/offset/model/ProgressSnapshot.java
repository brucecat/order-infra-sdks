package com.pengcheng.sdk.offset.model;

import java.util.Map;

/**
 * 账期对齐所需的进度快照。
 *
 * @param topic          主题
 * @param partition      分区
 * @param pullCursors    各组拉取游标 {group → offset}
 * @param doneCursors    各组已处理进度 {group → offset}
 * @param unifiedProgress 统一消费进度 = min(doneCursors)
 * @param watermark      水位线 = max(pullCursors)
 */
public record ProgressSnapshot(
        String topic,
        int partition,
        Map<String, Long> pullCursors,
        Map<String, Long> doneCursors,
        long unifiedProgress,
        long watermark
) {

    /** 统一进度是否追平水位线（可以打 checkpoint 并恢复所有暂停组）。 */
    public boolean aligned() {
        return unifiedProgress >= watermark;
    }

    /** 某组是否已到达水位线边界（需要主动刹车）。 */
    public boolean reachedWatermark(String group) {
        Long pull = pullCursors.get(group);
        return pull != null && pull >= watermark;
    }
}
