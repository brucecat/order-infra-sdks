package com.pengcheng.sdk.offset.autoconfigure;

import com.pengcheng.sdk.offset.api.DefaultOffsetManager;
import com.pengcheng.sdk.offset.api.OffsetManager;
import com.pengcheng.sdk.offset.engine.OffsetManagedConsumerFactory;
import com.pengcheng.sdk.offset.spi.AccountPeriod;
import com.pengcheng.sdk.offset.spi.CommitPolicy;
import com.pengcheng.sdk.offset.spi.OffsetStore;
import com.pengcheng.sdk.offset.spi.WatermarkPolicy;
import com.pengcheng.sdk.offset.store.RedisOffsetStore;
import com.pengcheng.sdk.offset.support.BusinessSuccessCommitPolicy;
import com.pengcheng.sdk.offset.support.ConfigurableAccountPeriod;
import com.pengcheng.sdk.offset.support.MaxPullCursorWatermarkPolicy;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * SDK 1 自动配置入口：双层游标 + 水位线账期对齐。
 *
 * <p>所有默认 Bean 均可用业务自定义 Bean 覆盖（{@code @ConditionalOnMissingBean}）。</p>
 */
@AutoConfiguration
@ConditionalOnProperty(prefix = "sdk.kafka-offset", name = "enabled", havingValue = "true")
@EnableConfigurationProperties(KafkaOffsetProperties.class)
public class KafkaOffsetAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(OffsetStore.class)
    public OffsetStore kafkaOffsetStore(StringRedisTemplate redisTemplate, KafkaOffsetProperties properties) {
        return new RedisOffsetStore(redisTemplate, properties.getRedisKeyPrefix(), properties.getGroups());
    }

    @Bean
    @ConditionalOnMissingBean(WatermarkPolicy.class)
    public WatermarkPolicy kafkaWatermarkPolicy() {
        return new MaxPullCursorWatermarkPolicy();
    }

    @Bean
    @ConditionalOnMissingBean(CommitPolicy.class)
    public CommitPolicy kafkaOffsetCommitPolicy() {
        return new BusinessSuccessCommitPolicy();
    }

    @Bean
    @ConditionalOnMissingBean(AccountPeriod.class)
    public AccountPeriod kafkaAccountPeriod(KafkaOffsetProperties properties) {
        return new ConfigurableAccountPeriod(properties.getAccountPeriod());
    }

    @Bean
    @ConditionalOnMissingBean(OffsetManager.class)
    public OffsetManager kafkaOffsetManager(OffsetStore store) {
        return new DefaultOffsetManager(store);
    }

    @Bean
    @ConditionalOnMissingBean(OffsetManagedConsumerFactory.class)
    public OffsetManagedConsumerFactory offsetManagedConsumerFactory(
            KafkaOffsetProperties properties, OffsetStore store, WatermarkPolicy watermarkPolicy,
            CommitPolicy commitPolicy, AccountPeriod accountPeriod) {
        return new OffsetManagedConsumerFactory(properties, store, watermarkPolicy, commitPolicy, accountPeriod);
    }
}
