package com.pengcheng.sdk.cache.autoconfigure;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.pengcheng.sdk.cache.api.PublicDataCache;
import com.pengcheng.sdk.cache.spi.CacheEventSource;
import com.pengcheng.sdk.cache.spi.CacheKeyGenerator;
import com.pengcheng.sdk.cache.spi.LocalCacheInvalidator;
import com.pengcheng.sdk.cache.support.BinlogCacheEventConsumer;
import com.pengcheng.sdk.cache.support.CanalCacheKafkaListener;
import com.pengcheng.sdk.cache.support.DefaultCacheKeyGenerator;
import com.pengcheng.sdk.cache.support.DefaultPublicDataCache;
import com.pengcheng.sdk.cache.support.RedisPubSubInvalidator;
import com.pengcheng.sdk.common.util.DurationUtil;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

/**
 * SDK 3 自动配置：Caffeine L1 + Redis L2 + binlog 事件驱动失效。
 *
 * <p>所有默认 Bean 均可用业务自定义 Bean 覆盖。</p>
 */
@AutoConfiguration
@ConditionalOnProperty(prefix = "sdk.cache", name = "enabled", havingValue = "true")
@EnableConfigurationProperties(CacheProperties.class)
public class CacheAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(ObjectMapper.class)
    public ObjectMapper cacheObjectMapper() {
        return new ObjectMapper();
    }

    @Bean
    @ConditionalOnMissingBean(CacheKeyGenerator.class)
    public CacheKeyGenerator cacheKeyGenerator(CacheProperties properties) {
        return new DefaultCacheKeyGenerator();
    }

    @Bean
    @ConditionalOnMissingBean(name = "publicCacheL1")
    public com.github.benmanes.caffeine.cache.Cache<String, Object> publicCacheL1(CacheProperties properties) {
        return Caffeine.newBuilder()
                .maximumSize(properties.getL1MaxSize())
                .expireAfterWrite(DurationUtil.parse(properties.getL1Ttl()))
                .build();
    }

    @Bean
    @ConditionalOnMissingBean(LocalCacheInvalidator.class)
    public LocalCacheInvalidator cacheInvalidator(StringRedisTemplate redis,
                                                  com.github.benmanes.caffeine.cache.Cache<String, Object> l1,
                                                  CacheProperties properties) {
        return new RedisPubSubInvalidator(redis, l1, properties.isInvalidateBroadcast());
    }

    @Bean
    @ConditionalOnMissingBean(PublicDataCache.class)
    public PublicDataCache publicDataCache(com.github.benmanes.caffeine.cache.Cache<String, Object> l1,
                                           StringRedisTemplate redis, LocalCacheInvalidator invalidator,
                                           CacheProperties properties, ObjectMapper mapper) {
        return new DefaultPublicDataCache(l1, redis, invalidator,
                DurationUtil.parse(properties.getL2Ttl()), mapper);
    }

    @Bean
    @ConditionalOnMissingBean(CacheEventSource.class)
    public CacheEventSource cacheEventSource(CacheKeyGenerator keyGenerator, StringRedisTemplate redis,
                                             PublicDataCache cache, CacheProperties properties) {
        return new BinlogCacheEventConsumer(keyGenerator, redis, (DefaultPublicDataCache) cache, properties);
    }

    /**
     * Canal 事件消费容器：使用独立的 consumer group 消费 canal.public.data。
     * bootstrap 地址来自 Spring Kafka 标准配置 spring.kafka.bootstrap-servers。
     */
    @Bean
    @ConditionalOnMissingBean(name = "canalCacheListenerContainer")
    public ConcurrentMessageListenerContainer<String, String> canalCacheListenerContainer(
            CacheEventSource eventSource, ObjectMapper mapper, CacheProperties properties,
            org.springframework.core.env.Environment env) {
        CanalCacheKafkaListener listener = new CanalCacheKafkaListener(eventSource, mapper, properties);
        String bootstrap = env.getProperty("spring.kafka.bootstrap-servers", "localhost:9092");
        String group = env.getProperty("spring.kafka.consumer.group-id", "sdk-cache-invalidator");
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        ConsumerFactory<String, String> factory = new DefaultKafkaConsumerFactory<>(props);
        ContainerProperties containerProps = new ContainerProperties(properties.getCanalTopic());
        org.springframework.kafka.listener.MessageListener<String, String> messageListener = listener::onMessage;
        containerProps.setMessageListener(messageListener);
        ConcurrentMessageListenerContainer<String, String> container =
                new ConcurrentMessageListenerContainer<>(factory, containerProps);
        container.setAutoStartup(true);
        return container;
    }

    /** Pub/Sub 订阅容器：接收其他实例广播的 L1 失效消息。 */
    @Bean
    @ConditionalOnMissingBean(name = "cacheInvalidateListenerContainer")
    public org.springframework.data.redis.listener.RedisMessageListenerContainer cacheInvalidateListenerContainer(
            StringRedisTemplate redis,
            com.github.benmanes.caffeine.cache.Cache<String, Object> l1,
            CacheProperties properties) {
        RedisPubSubInvalidator inv = new RedisPubSubInvalidator(redis, l1, properties.isInvalidateBroadcast());
        return inv.listenerContainer();
    }
}
