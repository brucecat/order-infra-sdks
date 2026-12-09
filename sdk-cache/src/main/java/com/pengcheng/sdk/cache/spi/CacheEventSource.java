package com.pengcheng.sdk.cache.spi;

import com.pengcheng.sdk.cache.model.CacheInvalidateEvent;

/**
 * 【扩展点】binlog 变更事件来源。
 *
 * <p>默认实现（Stage 1）：Kafka 消费 {@code canal.public.data}。</p>
 */
public interface CacheEventSource {

    /**
     * 消费并转换事件；重复/过期事件由实现方按 binlogPos 丢弃。
     */
    void consume(CacheInvalidateEvent event);
}
