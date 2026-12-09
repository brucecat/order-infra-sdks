package com.pengcheng.sdk.offset.spi;

import com.pengcheng.sdk.offset.model.ProgressSnapshot;

/**
 * 【扩展点】进度存储（双层游标 + 水位线）。
 *
 * <p>Redis Key 约定（按 topic-partition 粒度）：</p>
 * <pre>
 * sdk:offset:pull:{topic}:{partition}:{group}   各组拉取游标
 * sdk:offset:done:{topic}:{partition}:{group}   各组已处理进度
 * sdk:offset:safe:{topic}:{partition}           统一消费进度 = min(done)
 * sdk:offset:watermark:{topic}:{partition}      水位线 = max(pull)
 * sdk:offset:checkpoint:{period}                账期 checkpoint
 * </pre>
 *
 * <p>默认实现（Stage 1）：{@code RedisOffsetStore}。</p>
 */
public interface OffsetStore {

    /** 读取某组拉取游标；无记录返回 {@link #UNKNOWN_OFFSET}。 */
    long loadPullCursor(String topic, int partition, String group);

    /** 拉取后立即更新该组拉取游标（各组独立，互不阻塞）。 */
    void updatePullCursor(String topic, int partition, String group, long offset);

    /** 业务成功处理后更新该组已处理进度。 */
    void updateProcessedCursor(String topic, int partition, String group, long offset);

    /** 读取统一消费进度 = min(各组已处理进度)。 */
    long loadUnifiedProgress(String topic, int partition);

    /** 读取水位线 = max(各组拉取游标)。 */
    long loadWatermark(String topic, int partition);

    /** 一次性读取账期对齐所需的全部进度快照。 */
    ProgressSnapshot snapshot(String topic, int partition);

    /** 写入账期 checkpoint 标记。 */
    void markCheckpoint(String period, long offset);

    /** 读取账期 checkpoint；无记录返回 {@link #UNKNOWN_OFFSET}。 */
    long loadCheckpoint(String period);

    long UNKNOWN_OFFSET = -1L;
}
