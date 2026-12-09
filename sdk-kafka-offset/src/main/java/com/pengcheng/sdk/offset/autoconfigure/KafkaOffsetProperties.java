package com.pengcheng.sdk.offset.autoconfigure;

import com.pengcheng.sdk.common.config.ConfigValidator;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.ArrayList;
import java.util.List;

/**
 * SDK 1 配置属性（双层游标 + 水位线账期）。
 *
 * <pre>
 * sdk:
 *   kafka-offset:
 *     enabled: true
 *     mode: watermark                  # simple | watermark
 *     redis-key-prefix: sdk:offset
 *     groups: [inventory-order-paid, stats-order-paid, notify-order-paid]
 *     account-period: 5m
 *     daily-checkpoint-cron: "0 0 0 * * ?"
 *     max-watermark-lag: 5000
 *     pause-poll-interval-ms: 100
 * </pre>
 */
@ConfigurationProperties(prefix = "sdk.kafka-offset")
public class KafkaOffsetProperties implements ConfigValidator {

    private boolean enabled;
    private String mode = "watermark";
    private String redisKeyPrefix = "sdk:offset";
    private List<String> groups = new ArrayList<>();
    private String accountPeriod = "5m";
    private String dailyCheckpointCron = "0 0 0 * * ?";
    private long maxWatermarkLag = 5000L;
    private long pausePollIntervalMs = 100L;
    private boolean fallbackToKafkaCommit = false;

    @Override
    public String validate() {
        if (!enabled) {
            return null;
        }
        if (!"simple".equals(mode) && !"watermark".equals(mode)) {
            return "sdk.kafka-offset.mode must be 'simple' or 'watermark'";
        }
        if ("watermark".equals(mode) && groups.size() < 2) {
            return "sdk.kafka-offset.groups must contain at least 2 groups in watermark mode";
        }
        if (redisKeyPrefix == null || redisKeyPrefix.isBlank()) {
            return "sdk.kafka-offset.redis-key-prefix must not be blank";
        }
        if (accountPeriod == null || accountPeriod.isBlank()) {
            return "sdk.kafka-offset.account-period must not be blank";
        }
        if (maxWatermarkLag <= 0) {
            return "sdk.kafka-offset.max-watermark-lag must be positive";
        }
        if (pausePollIntervalMs <= 0) {
            return "sdk.kafka-offset.pause-poll-interval-ms must be positive";
        }
        return null;
    }

    public boolean isEnabled() { return enabled; }
    public void setEnabled(boolean enabled) { this.enabled = enabled; }

    public String getMode() { return mode; }
    public void setMode(String mode) { this.mode = mode; }

    public String getRedisKeyPrefix() { return redisKeyPrefix; }
    public void setRedisKeyPrefix(String redisKeyPrefix) { this.redisKeyPrefix = redisKeyPrefix; }

    public List<String> getGroups() { return groups; }
    public void setGroups(List<String> groups) { this.groups = groups; }

    public String getAccountPeriod() { return accountPeriod; }
    public void setAccountPeriod(String accountPeriod) { this.accountPeriod = accountPeriod; }

    public String getDailyCheckpointCron() { return dailyCheckpointCron; }
    public void setDailyCheckpointCron(String dailyCheckpointCron) { this.dailyCheckpointCron = dailyCheckpointCron; }

    public long getMaxWatermarkLag() { return maxWatermarkLag; }
    public void setMaxWatermarkLag(long maxWatermarkLag) { this.maxWatermarkLag = maxWatermarkLag; }

    public long getPausePollIntervalMs() { return pausePollIntervalMs; }
    public void setPausePollIntervalMs(long pausePollIntervalMs) { this.pausePollIntervalMs = pausePollIntervalMs; }

    public boolean isFallbackToKafkaCommit() { return fallbackToKafkaCommit; }
    public void setFallbackToKafkaCommit(boolean fallbackToKafkaCommit) { this.fallbackToKafkaCommit = fallbackToKafkaCommit; }
}
