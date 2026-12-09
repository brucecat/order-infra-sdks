package com.pengcheng.sdk.message.autoconfigure;

import com.pengcheng.sdk.common.config.ConfigValidator;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * SDK 4 配置属性。
 *
 * <pre>
 * sdk:
 *   local-message:
 *     enabled: true
 *     table: t_local_message
 *     scan-cron: "0/10 * * * * ?"
 *     scan-batch-size: 200
 *     max-retry: 3
 *     backoff-base-ms: 1000
 *     dead-letter-topic: order.created.dlq
 *     alarm-topic: alarm.topic
 *     reconcile-cron: "0 0 2 * * ?"
 * </pre>
 */
@ConfigurationProperties(prefix = "sdk.local-message")
public class LocalMessageProperties implements ConfigValidator {

    private boolean enabled;
    private String table = "t_local_message";
    private String scanCron = "0/10 * * * * ?";
    private int scanBatchSize = 200;
    private int maxRetry = 3;
    private long backoffBaseMs = 1000L;
    private int processingTimeoutMin = 5;
    private String deadLetterTopic = "order.created.dlq";
    private String alarmTopic = "alarm.topic";
    private String reconcileCron = "0 0 2 * * ?";

    // 消费端 Redis 幂等（两阶段键）
    private boolean consumerIdempotencyEnabled = true;
    private String consumerKeyPrefix = "sdk:msg:consumed";
    private String consumerProcessingTtl = "5m";
    private String consumerDoneTtl = "7d";

    @Override
    public String validate() {
        if (!enabled) {
            return null;
        }
        if (table == null || table.isBlank()) {
            return "sdk.local-message.table must not be blank";
        }
        if (scanBatchSize <= 0) {
            return "sdk.local-message.scan-batch-size must be positive";
        }
        if (maxRetry < 0 || maxRetry > 10) {
            return "sdk.local-message.max-retry must be between 0 and 10";
        }
        if (deadLetterTopic == null || deadLetterTopic.isBlank()) {
            return "sdk.local-message.dead-letter-topic must not be blank";
        }
        if (alarmTopic == null || alarmTopic.isBlank()) {
            return "sdk.local-message.alarm-topic must not be blank";
        }
        if (consumerIdempotencyEnabled) {
            if (consumerKeyPrefix == null || consumerKeyPrefix.isBlank()) {
                return "sdk.local-message.consumer-key-prefix must not be blank";
            }
            if (consumerProcessingTtl == null || consumerProcessingTtl.isBlank()) {
                return "sdk.local-message.consumer-processing-ttl must not be blank";
            }
            if (consumerDoneTtl == null || consumerDoneTtl.isBlank()) {
                return "sdk.local-message.consumer-done-ttl must not be blank";
            }
        }
        return null;
    }

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getTable() {
        return table;
    }

    public void setTable(String table) {
        this.table = table;
    }

    public String getScanCron() {
        return scanCron;
    }

    public void setScanCron(String scanCron) {
        this.scanCron = scanCron;
    }

    public int getScanBatchSize() {
        return scanBatchSize;
    }

    public void setScanBatchSize(int scanBatchSize) {
        this.scanBatchSize = scanBatchSize;
    }

    public int getMaxRetry() {
        return maxRetry;
    }

    public void setMaxRetry(int maxRetry) {
        this.maxRetry = maxRetry;
    }

    public long getBackoffBaseMs() {
        return backoffBaseMs;
    }

    public void setBackoffBaseMs(long backoffBaseMs) {
        this.backoffBaseMs = backoffBaseMs;
    }

    public int getProcessingTimeoutMin() {
        return processingTimeoutMin;
    }

    public void setProcessingTimeoutMin(int processingTimeoutMin) {
        this.processingTimeoutMin = processingTimeoutMin;
    }

    public String getDeadLetterTopic() {
        return deadLetterTopic;
    }

    public void setDeadLetterTopic(String deadLetterTopic) {
        this.deadLetterTopic = deadLetterTopic;
    }

    public String getAlarmTopic() {
        return alarmTopic;
    }

    public void setAlarmTopic(String alarmTopic) {
        this.alarmTopic = alarmTopic;
    }

    public String getReconcileCron() {
        return reconcileCron;
    }

    public void setReconcileCron(String reconcileCron) {
        this.reconcileCron = reconcileCron;
    }

    public boolean isConsumerIdempotencyEnabled() {
        return consumerIdempotencyEnabled;
    }

    public void setConsumerIdempotencyEnabled(boolean consumerIdempotencyEnabled) {
        this.consumerIdempotencyEnabled = consumerIdempotencyEnabled;
    }

    public String getConsumerKeyPrefix() {
        return consumerKeyPrefix;
    }

    public void setConsumerKeyPrefix(String consumerKeyPrefix) {
        this.consumerKeyPrefix = consumerKeyPrefix;
    }

    public String getConsumerProcessingTtl() {
        return consumerProcessingTtl;
    }

    public void setConsumerProcessingTtl(String consumerProcessingTtl) {
        this.consumerProcessingTtl = consumerProcessingTtl;
    }

    public String getConsumerDoneTtl() {
        return consumerDoneTtl;
    }

    public void setConsumerDoneTtl(String consumerDoneTtl) {
        this.consumerDoneTtl = consumerDoneTtl;
    }
}
