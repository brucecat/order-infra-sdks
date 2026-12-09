package com.pengcheng.sdk.search.autoconfigure;

import com.pengcheng.sdk.common.config.ConfigValidator;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * SDK 2 配置属性。
 *
 * <pre>
 * sdk:
 *   order-search:
 *     enabled: true
 *     es-hosts: localhost:9200
 *     es-index: order_wide_v1
 *     sql-dialect: restricted
 *     fallback-to-db: true
 *     search-after-max: 10000
 * </pre>
 */
@ConfigurationProperties(prefix = "sdk.order-search")
public class OrderSearchProperties implements ConfigValidator {

    private boolean enabled;
    private String esHosts = "localhost:9200";
    private String esIndex = "order_wide_v1";
    private String sqlDialect = "restricted";
    private boolean fallbackToDb = true;
    private int searchAfterMax = 10000;

    @Override
    public String validate() {
        if (!enabled) {
            return null;
        }
        if (esHosts == null || esHosts.isBlank()) {
            return "sdk.order-search.es-hosts must not be blank";
        }
        if (esIndex == null || esIndex.isBlank()) {
            return "sdk.order-search.es-index must not be blank";
        }
        if (!"restricted".equals(sqlDialect)) {
            return "sdk.order-search.sql-dialect must be 'restricted' (whitelist only)";
        }
        if (searchAfterMax <= 0) {
            return "sdk.order-search.search-after-max must be positive";
        }
        return null;
    }

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getEsHosts() {
        return esHosts;
    }

    public void setEsHosts(String esHosts) {
        this.esHosts = esHosts;
    }

    public String getEsIndex() {
        return esIndex;
    }

    public void setEsIndex(String esIndex) {
        this.esIndex = esIndex;
    }

    public String getSqlDialect() {
        return sqlDialect;
    }

    public void setSqlDialect(String sqlDialect) {
        this.sqlDialect = sqlDialect;
    }

    public boolean isFallbackToDb() {
        return fallbackToDb;
    }

    public void setFallbackToDb(boolean fallbackToDb) {
        this.fallbackToDb = fallbackToDb;
    }

    public int getSearchAfterMax() {
        return searchAfterMax;
    }

    public void setSearchAfterMax(int searchAfterMax) {
        this.searchAfterMax = searchAfterMax;
    }
}
