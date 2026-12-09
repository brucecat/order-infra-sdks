package com.pengcheng.sdk.cache.spi;

/**
 * 【扩展点】L1（Caffeine）跨实例失效策略。
 *
 * <p>默认实现（Stage 1）：Redis Pub/Sub 广播 + 本地删除；短 TTL 作为离线实例兜底。</p>
 */
public interface LocalCacheInvalidator {

    /**
     * 广播失效消息，使所有应用实例删除本地 key。
     */
    void broadcastInvalidate(String cacheKey);

    /**
     * 处理接收到的广播消息（本实例删除本地 key）。
     */
    void onInvalidate(String cacheKey);
}
