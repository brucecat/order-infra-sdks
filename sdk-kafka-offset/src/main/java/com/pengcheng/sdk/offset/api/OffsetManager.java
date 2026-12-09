package com.pengcheng.sdk.offset.api;

import com.pengcheng.sdk.offset.model.ProgressSnapshot;

/**
 * 【门面】消费进度运维入口。
 *
 * <p>Stage 1 提供默认实现，支持进度查询 / 回放 / checkpoint 查看。</p>
 */
public interface OffsetManager {

    /** 查询某组拉取游标；无记录返回 -1。 */
    long pullCursor(String topic, int partition, String group);

    /** 查询统一消费进度；无记录返回 -1。 */
    long unifiedProgress(String topic, int partition);

    /** 查询水位线；无记录返回 -1。 */
    long watermark(String topic, int partition);

    /** 一次性查看账期对齐快照。 */
    ProgressSnapshot snapshot(String topic, int partition);

    /** 重置某组拉取游标（重启后自动 seek），用于补单回放。 */
    void resetPullCursor(String topic, int partition, String group, long offset);

    /** 查看账期 checkpoint。 */
    long checkpoint(String period);
}
