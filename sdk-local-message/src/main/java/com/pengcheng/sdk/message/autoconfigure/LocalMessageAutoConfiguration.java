package com.pengcheng.sdk.message.autoconfigure;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pengcheng.sdk.message.api.DefaultLocalMessageTemplate;
import com.pengcheng.sdk.message.api.LocalMessageTemplate;
import com.pengcheng.sdk.message.engine.MessageScanEngine;
import com.pengcheng.sdk.message.job.LocalMessageJob;
import com.pengcheng.sdk.message.spi.AlarmNotifier;
import com.pengcheng.sdk.message.spi.ConsumerIdempotencyGuard;
import com.pengcheng.sdk.message.spi.DeadLetterHandler;
import com.pengcheng.sdk.message.spi.MessageReconciler;
import com.pengcheng.sdk.message.spi.MessageRepository;
import com.pengcheng.sdk.message.spi.MessageSender;
import com.pengcheng.sdk.message.spi.RetryPolicy;
import com.pengcheng.sdk.message.support.DefaultMessageReconciler;
import com.pengcheng.sdk.message.support.ExponentialBackoffPolicy;
import com.pengcheng.sdk.message.support.IdempotentExecutor;
import com.pengcheng.sdk.message.support.JdbcMessageRepository;
import com.pengcheng.sdk.message.support.KafkaAlarmNotifier;
import com.pengcheng.sdk.message.support.KafkaDeadLetterHandler;
import com.pengcheng.sdk.message.support.KafkaMessageSender;
import com.pengcheng.sdk.message.support.RedisIdempotencyGuard;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;

/**
 * SDK 4 自动配置：事务消息落库 + XxlJob 扫描发送 + 重试/死信/告警 + T+1 对账 + 消费端幂等。
 *
 * <p>所有默认 Bean 均可用业务自定义 Bean 覆盖。</p>
 */
@AutoConfiguration
@ConditionalOnProperty(prefix = "sdk.local-message", name = "enabled", havingValue = "true")
@EnableConfigurationProperties(LocalMessageProperties.class)
public class LocalMessageAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(ObjectMapper.class)
    public ObjectMapper localMessageObjectMapper() {
        return new ObjectMapper();
    }

    @Bean
    @ConditionalOnMissingBean(MessageRepository.class)
    public MessageRepository localMessageRepository(JdbcTemplate jdbc, LocalMessageProperties properties) {
        return new JdbcMessageRepository(jdbc, properties);
    }

    @Bean
    @ConditionalOnMissingBean(LocalMessageTemplate.class)
    public LocalMessageTemplate localMessageTemplate(MessageRepository repository, ObjectMapper mapper) {
        return new DefaultLocalMessageTemplate(repository, mapper);
    }

    @Bean
    @ConditionalOnMissingBean(MessageSender.class)
    public MessageSender localMessageSender(KafkaTemplate<String, String> kafkaTemplate) {
        return new KafkaMessageSender(kafkaTemplate);
    }

    @Bean
    @ConditionalOnMissingBean(RetryPolicy.class)
    public RetryPolicy localMessageRetryPolicy(LocalMessageProperties properties) {
        return new ExponentialBackoffPolicy(properties.getBackoffBaseMs());
    }

    @Bean
    @ConditionalOnMissingBean(AlarmNotifier.class)
    public AlarmNotifier localMessageAlarmNotifier(KafkaTemplate<String, String> kafkaTemplate,
                                                   ObjectMapper mapper, LocalMessageProperties properties) {
        return new KafkaAlarmNotifier(kafkaTemplate, mapper, properties);
    }

    @Bean
    @ConditionalOnMissingBean(DeadLetterHandler.class)
    public DeadLetterHandler localMessageDeadLetterHandler(KafkaTemplate<String, String> kafkaTemplate,
                                                           ObjectMapper mapper, LocalMessageProperties properties,
                                                           AlarmNotifier alarmNotifier) {
        return new KafkaDeadLetterHandler(kafkaTemplate, mapper, properties, alarmNotifier);
    }

    @Bean
    @ConditionalOnMissingBean(MessageScanEngine.class)
    public MessageScanEngine localMessageScanEngine(MessageRepository repository, MessageSender sender,
                                                    RetryPolicy retryPolicy, DeadLetterHandler deadLetterHandler,
                                                    LocalMessageProperties properties) {
        return new MessageScanEngine(repository, sender, retryPolicy, deadLetterHandler, properties);
    }

    @Bean
    @ConditionalOnMissingBean(MessageReconciler.class)
    public MessageReconciler localMessageReconciler(MessageRepository repository, AlarmNotifier alarmNotifier,
                                                    LocalMessageProperties properties) {
        return new DefaultMessageReconciler(repository, alarmNotifier, properties);
    }

    @Bean
    @ConditionalOnMissingBean(LocalMessageJob.class)
    public LocalMessageJob localMessageJob(MessageScanEngine scanEngine, MessageReconciler reconciler) {
        return new LocalMessageJob(scanEngine, reconciler);
    }

    @Bean
    @ConditionalOnMissingBean(ConsumerIdempotencyGuard.class)
    public ConsumerIdempotencyGuard localMessageIdempotencyGuard(StringRedisTemplate redis,
                                                                 LocalMessageProperties properties) {
        return new RedisIdempotencyGuard(redis, properties.getConsumerKeyPrefix());
    }

    @Bean
    @ConditionalOnMissingBean(IdempotentExecutor.class)
    public IdempotentExecutor localMessageIdempotentExecutor(ConsumerIdempotencyGuard guard,
                                                             LocalMessageProperties properties) {
        return new IdempotentExecutor(guard, properties);
    }
}
