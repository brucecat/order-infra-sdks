package com.pengcheng.sdk.cache.autoconfigure;

import com.pengcheng.sdk.common.config.ConfigValidator;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.ArrayList;
import java.util.List;

/**
 * SDK 3 配置属性。
 *
 * <pre>
 * sdk:
 *   cache:
 *     enabled: true
 *     l1-max-size: 10000
 *     l1-ttl: 60s
 *     l2-ttl: 30m
 *     canal-topic: canal.public.data
 *     tables: [t_shipping_template, t_coupon_rule, t_region]
 *     invalidate-broadcast: true
 * </pre>
 */
@ConfigurationProperties(prefix = "sdk.cache")
public class CacheProperties implements ConfigValidator {

    private boolean enabled;
    private int l1MaxSize = 10000;
    private String l1Ttl = "60s";
    private String l2Ttl = "30m";
    private String canalTopic = "canal.public.data";
    private List<String> tables = new ArrayList<>();
    private boolean invalidateBroadcast = true;

    @Override
    public String validate() {
        if (!enabled) {
            return null;
        }
        if (l1MaxSize <= 0) {
            return "sdk.cache.l1-max-size must be positive";
        }
        if (canalTopic == null || canalTopic.isBlank()) {
            return "sdk.cache.canal-topic must not be blank";
        }
        if (tables.isEmpty()) {
            return "sdk.cache.tables must contain at least one public table";
        }
        return null;
    }

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public int getL1MaxSize() {
        return l1MaxSize;
    }

    public void setL1MaxSize(int l1MaxSize) {
        this.l1MaxSize = l1MaxSize;
    }

    public String getL1Ttl() {
        return l1Ttl;
    }

    public void setL1Ttl(String l1Ttl) {
        this.l1Ttl = l1Ttl;
    }

    public String getL2Ttl() {
        return l2Ttl;
    }

    public void setL2Ttl(String l2Ttl) {
        this.l2Ttl = l2Ttl;
    }

    public String getCanalTopic() {
        return canalTopic;
    }

    public void setCanalTopic(String canalTopic) {
        this.canalTopic = canalTopic;
    }

    public List<String> getTables() {
        return tables;
    }

    public void setTables(List<String> tables) {
        this.tables = tables;
    }

    public boolean isInvalidateBroadcast() {
        return invalidateBroadcast;
    }

    public void setInvalidateBroadcast(boolean invalidateBroadcast) {
        this.invalidateBroadcast = invalidateBroadcast;
    }
}
