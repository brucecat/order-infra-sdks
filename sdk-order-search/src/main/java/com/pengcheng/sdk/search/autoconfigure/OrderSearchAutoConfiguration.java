package com.pengcheng.sdk.search.autoconfigure;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pengcheng.sdk.search.api.DefaultOrderSearchClient;
import com.pengcheng.sdk.search.api.OrderSearchClient;
import com.pengcheng.sdk.search.spi.FallbackQuery;
import com.pengcheng.sdk.search.spi.SqlDialect;
import com.pengcheng.sdk.search.support.EsRestGateway;
import com.pengcheng.sdk.search.support.RestrictedSqlDialect;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

import java.util.Optional;

/**
 * SDK 2 自动配置：受限 SQL → ES DSL → ES → 结果映射，失败可回退主表。
 *
 * <p>所有默认 Bean 均可用业务自定义 Bean 覆盖（{@code @ConditionalOnMissingBean}）。</p>
 */
@AutoConfiguration
@ConditionalOnProperty(prefix = "sdk.order-search", name = "enabled", havingValue = "true")
@EnableConfigurationProperties(OrderSearchProperties.class)
public class OrderSearchAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(ObjectMapper.class)
    public ObjectMapper orderSearchObjectMapper() {
        return new ObjectMapper();
    }

    @Bean
    @ConditionalOnMissingBean(SqlDialect.class)
    public SqlDialect orderSearchSqlDialect(ObjectMapper mapper) {
        return new RestrictedSqlDialect(mapper);
    }

    @Bean
    @ConditionalOnMissingBean(EsRestGateway.class)
    public EsRestGateway orderSearchEsGateway(OrderSearchProperties properties, ObjectMapper mapper) {
        return new EsRestGateway(properties.getEsHosts(), properties.getEsIndex(), mapper);
    }

    @Bean
    @ConditionalOnMissingBean(OrderSearchClient.class)
    public OrderSearchClient orderSearchClient(SqlDialect dialect, EsRestGateway gateway,
                                               ObjectMapper mapper, OrderSearchProperties properties,
                                               Optional<FallbackQuery> fallbackQuery) {
        return new DefaultOrderSearchClient(dialect, gateway, mapper, properties, fallbackQuery.orElse(null));
    }
}
