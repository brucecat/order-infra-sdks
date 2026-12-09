package com.pengcheng.sdk.cache.support;

import com.github.benmanes.caffeine.cache.Cache;
import com.pengcheng.sdk.cache.spi.LocalCacheInvalidator;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;

import java.nio.charset.StandardCharsets;

/**
 * L1 跨实例失效：Redis Pub/Sub 广播 + 本地删除。
 *
 * <p>广播不可靠（实例离线会丢消息），因此 L1 另设短 TTL 兜底。
 * 本类同时是发布者与订阅监听器，{@code broadcastInvalidate} 发消息，
 * {@code onMessage} 收消息后删除本实例 L1。</p>
 */
public class RedisPubSubInvalidator implements LocalCacheInvalidator, MessageListener {

    public static final String CHANNEL = "sdk:cache:invalidate";

    private final StringRedisTemplate redis;
    private final Cache<String, Object> l1;
    private final boolean broadcastEnabled;

    public RedisPubSubInvalidator(StringRedisTemplate redis, Cache<String, Object> l1, boolean broadcastEnabled) {
        this.redis = redis;
        this.l1 = l1;
        this.broadcastEnabled = broadcastEnabled;
    }

    @Override
    public void broadcastInvalidate(String cacheKey) {
        onInvalidate(cacheKey); // 本实例立即删除
        if (broadcastEnabled) {
            redis.convertAndSend(CHANNEL, cacheKey);
        }
    }

    @Override
    public void onInvalidate(String cacheKey) {
        l1.invalidate(cacheKey);
    }

    @Override
    public void onMessage(Message message, byte[] pattern) {
        String key = new String(message.getBody(), StandardCharsets.UTF_8);
        onInvalidate(key);
    }

    /** 供自动配置注册订阅容器。 */
    public RedisMessageListenerContainer listenerContainer() {
        RedisMessageListenerContainer container = new RedisMessageListenerContainer();
        container.setConnectionFactory(redis.getConnectionFactory());
        container.addMessageListener(this, new ChannelTopic(CHANNEL));
        return container;
    }
}
