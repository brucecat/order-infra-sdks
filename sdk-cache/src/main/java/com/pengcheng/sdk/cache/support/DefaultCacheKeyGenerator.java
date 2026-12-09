package com.pengcheng.sdk.cache.support;

import com.pengcheng.sdk.cache.spi.CacheKeyGenerator;

/**
 * 默认缓存 Key 生成器：{@code sdk:cache:public:{table}:{pk}}。
 *
 * <p>L1（Caffeine）与 L2（Redis）共用同一 key，保证失效时两级一致。</p>
 */
public class DefaultCacheKeyGenerator implements CacheKeyGenerator {

    private final String prefix;

    public DefaultCacheKeyGenerator() {
        this("sdk:cache:public");
    }

    public DefaultCacheKeyGenerator(String prefix) {
        this.prefix = prefix;
    }

    @Override
    public String key(String table, Object primaryKey) {
        return prefix + ":" + table + ":" + primaryKey;
    }
}
