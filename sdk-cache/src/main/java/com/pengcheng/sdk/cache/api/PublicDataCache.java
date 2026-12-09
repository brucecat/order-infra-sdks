package com.pengcheng.sdk.cache.api;

import java.util.function.Function;

/**
 * 【门面】公共数据两级缓存入口。
 *
 * <p>Stage 1 提供默认实现：get 走 L1 → L2 → DB 回源并回填；写路径由 binlog 事件自动失效。</p>
 */
public interface PublicDataCache {

    /**
     * @param cacheKey 缓存键（由 CacheKeyGenerator 生成）
     * @param id       主键，用于回源
     * @param loader   回源函数
     */
    <V> V get(String cacheKey, Object id, Function<Object, V> loader);

    /**
     * 主动失效（供运维或补偿任务使用）。
     */
    void invalidate(String cacheKey);
}
