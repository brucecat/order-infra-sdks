package com.pengcheng.sdk.offset.api;

import com.pengcheng.sdk.offset.model.ProgressSnapshot;
import com.pengcheng.sdk.offset.spi.OffsetStore;

/**
 * {@link OffsetManager} 默认实现：纯委托给 {@link OffsetStore}，供运维与测试查询/回放。
 */
public class DefaultOffsetManager implements OffsetManager {

    private final OffsetStore store;

    public DefaultOffsetManager(OffsetStore store) {
        this.store = store;
    }

    @Override
    public long pullCursor(String topic, int partition, String group) {
        return store.loadPullCursor(topic, partition, group);
    }

    @Override
    public long unifiedProgress(String topic, int partition) {
        return store.loadUnifiedProgress(topic, partition);
    }

    @Override
    public long watermark(String topic, int partition) {
        return store.loadWatermark(topic, partition);
    }

    @Override
    public ProgressSnapshot snapshot(String topic, int partition) {
        return store.snapshot(topic, partition);
    }

    @Override
    public void resetPullCursor(String topic, int partition, String group, long offset) {
        store.updatePullCursor(topic, partition, group, offset);
    }

    @Override
    public long checkpoint(String period) {
        return store.loadCheckpoint(period);
    }
}
