package com.pengcheng.sdk.cache.support;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.jsontype.impl.LaissezFaireSubTypeValidator;
import com.github.benmanes.caffeine.cache.Cache;
import com.pengcheng.sdk.common.error.SdkErrorCode;
import com.pengcheng.sdk.common.error.SdkException;
import com.pengcheng.sdk.cache.api.PublicDataCache;
import com.pengcheng.sdk.cache.spi.LocalCacheInvalidator;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Duration;
import java.util.function.Function;

/**
 * 两级缓存门面默认实现：get 走 L1 → L2 → DB 回源并回填。
 *
 * <p>写路径由 binlog 事件驱动失效（见 BinlogCacheEventConsumer），业务无感。
 * L2 用 Jackson 带类型信息序列化，支持任意 POJO 往返。</p>
 */
public class DefaultPublicDataCache implements PublicDataCache {

    private final Cache<String, Object> l1;
    private final StringRedisTemplate redis;
    private final LocalCacheInvalidator invalidator;
    private final Duration l2Ttl;
    private final ObjectMapper mapper;

    public DefaultPublicDataCache(Cache<String, Object> l1, StringRedisTemplate redis,
                                  LocalCacheInvalidator invalidator, Duration l2Ttl, ObjectMapper mapper) {
        this.l1 = l1;
        this.redis = redis;
        this.invalidator = invalidator;
        this.l2Ttl = l2Ttl;
        // 三参数重载默认用 "@class" 作为类型属性，足以满足 POJO 往返
        this.mapper = mapper.copy().activateDefaultTyping(
                new LaissezFaireSubTypeValidator(), ObjectMapper.DefaultTyping.NON_FINAL);
    }

    @Override
    @SuppressWarnings("unchecked")
    public <V> V get(String cacheKey, Object id, Function<Object, V> loader) {
        // ① L1
        Object hit = l1.getIfPresent(cacheKey);
        if (hit != null) {
            return (V) hit;
        }
        // ② L2
        String json = redis.opsForValue().get(cacheKey);
        if (json != null) {
            V value = deserialize(cacheKey, json);
            if (value != null) {
                l1.put(cacheKey, value);
                return value;
            }
            // 反序列化失败已删除脏数据，继续回源
        }
        // ③ DB 回源
        V value;
        try {
            value = loader.apply(id);
        } catch (Exception e) {
            throw new SdkException(SdkErrorCode.CACHE_LOAD_FAILED, "load cache for " + cacheKey + " failed", e);
        }
        if (value != null) {
            redis.opsForValue().set(cacheKey, serialize(value), l2Ttl);
            l1.put(cacheKey, value);
        }
        return value;
    }

    @Override
    public void invalidate(String cacheKey) {
        invalidator.broadcastInvalidate(cacheKey); // 广播 + 本实例 L1 删除
        redis.delete(cacheKey);                     // L2 删除
    }

    private String serialize(Object value) {
        try {
            return mapper.writeValueAsString(value);
        } catch (Exception e) {
            throw new SdkException(SdkErrorCode.CACHE_LOAD_FAILED, "serialize cache value failed", e);
        }
    }

    @SuppressWarnings("unchecked")
    private <V> V deserialize(String cacheKey, String json) {
        try {
            return (V) mapper.readValue(json, Object.class);
        } catch (Exception e) {
            // 脏数据视为未命中：删除后回源，避免 permanently 缓存污染
            redis.delete(cacheKey);
            return null;
        }
    }
}
