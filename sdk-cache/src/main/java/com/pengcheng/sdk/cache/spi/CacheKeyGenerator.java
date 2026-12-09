package com.pengcheng.sdk.cache.spi;

/**
 * 【扩展点】表名 + 主键 → 缓存 Key。
 *
 * <p>默认实现（Stage 1）：{@code DefaultCacheKeyGenerator}，格式为 {@code sdk:cache:public:{table}:{pk}}。</p>
 */
public interface CacheKeyGenerator {

    String key(String table, Object primaryKey);
}
