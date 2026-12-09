package com.pengcheng.sdk.search.api;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.pengcheng.sdk.common.error.SdkErrorCode;
import com.pengcheng.sdk.common.error.SdkException;
import com.pengcheng.sdk.search.autoconfigure.OrderSearchProperties;
import com.pengcheng.sdk.search.model.SearchPage;
import com.pengcheng.sdk.search.spi.FallbackQuery;
import com.pengcheng.sdk.search.spi.QueryResultMapper;
import com.pengcheng.sdk.search.spi.SqlDialect;
import com.pengcheng.sdk.search.support.EsRestGateway;
import com.pengcheng.sdk.search.support.JacksonQueryResultMapper;
import com.pengcheng.sdk.search.support.SearchAfterToken;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * 订单检索门面默认实现。
 *
 * <p>流程：SQL 白名单校验 → DSL 转换 → ES 检索 → 结果映射。
 * 任一环节失败且开启 fallback-to-db 时回退主表（标记 fromFallback=true），
 * 否则抛明确异常（不返回可能失真的结果）。</p>
 */
public class DefaultOrderSearchClient implements OrderSearchClient {

    private final SqlDialect dialect;
    private final EsRestGateway gateway;
    private final ObjectMapper mapper;
    private final SearchAfterToken tokenCodec;
    private final OrderSearchProperties properties;
    private final FallbackQuery fallbackQuery;

    public DefaultOrderSearchClient(SqlDialect dialect, EsRestGateway gateway, ObjectMapper mapper,
                                    OrderSearchProperties properties, FallbackQuery fallbackQuery) {
        this.dialect = dialect;
        this.gateway = gateway;
        this.mapper = mapper;
        this.tokenCodec = new SearchAfterToken(mapper);
        this.properties = properties;
        this.fallbackQuery = fallbackQuery;
    }

    @Override
    public <T> SearchPage<T> query(String sql, Map<String, Object> params, Class<T> type) {
        if (!dialect.supports(sql)) {
            return fallback(sql, params, type, "SQL not in whitelist");
        }
        try {
            String dsl = dialect.toEsDsl(sql, params);
            JsonNode resp = gateway.search(dsl);
            return toPage(resp, sql, params, type, mapper);
        } catch (SdkException e) {
            if (e.retryable() && properties.isFallbackToDb()) {
                return fallback(sql, params, type, e.getMessage());
            }
            throw e;
        }
    }

    @Override
    public <T> SearchPage<T> queryNext(String nextToken, Class<T> type) {
        SearchAfterToken.Payload payload = tokenCodec.decode(nextToken);
        try {
            JsonNode dslNode = mapper.readTree(payload.dslJson());
            ObjectNode root = (ObjectNode) dslNode;
            ArrayNodeHolder.writeSearchAfter(root, payload.sortValues(), mapper);
            JsonNode resp = gateway.search(mapper.writeValueAsString(root));
            // queryNext 无原始 SQL，回退时用空 SQL（调用方应保证 token 来自 query）
            return toPage(resp, "", Map.of(), type, mapper);
        } catch (SdkException e) {
            throw e;
        } catch (Exception e) {
            throw new SdkException(SdkErrorCode.ES_UNAVAILABLE, "queryNext failed", e);
        }
    }

    private <T> SearchPage<T> toPage(JsonNode resp, String sql, Map<String, Object> params,
                                     Class<T> type, ObjectMapper mapper) {
        long total = resp.path("hits").path("total").path("value").asLong(0);
        JsonNode hits = resp.path("hits").path("hits");
        List<T> records = new ArrayList<>();
        List<Object> lastSort = null;
        if (hits.isArray()) {
            for (JsonNode hit : hits) {
                records.add(new JacksonQueryResultMapper<T>(mapper, type)
                        .map(hit.path("_source").toString()));
                JsonNode sort = hit.path("sort");
                if (sort.isArray()) {
                    List<Object> values = new ArrayList<>();
                    sort.forEach(n -> values.add(mapper.convertValue(n, Object.class)));
                    lastSort = values;
                }
            }
        }
        String nextToken = null;
        if (!records.isEmpty() && lastSort != null && records.size() < properties.getSearchAfterMax()) {
            nextToken = tokenCodec.encode(dialectSupports(sql) ? safeDsl(sql, params) : "{}", lastSort);
        }
        return new SearchPage<>(total, records, nextToken, false);
    }

    private boolean dialectSupports(String sql) {
        return sql != null && !sql.isBlank() && dialect.supports(sql);
    }

    private String safeDsl(String sql, Map<String, Object> params) {
        return dialect.toEsDsl(sql, params);
    }

    private <T> SearchPage<T> fallback(String sql, Map<String, Object> params, Class<T> type, String reason) {
        if (properties.isFallbackToDb() && fallbackQuery != null) {
            SearchPage<T> page = fallbackQuery.query(sql, params, type);
            return new SearchPage<>(page.total(), page.records(), page.nextToken(), true);
        }
        throw new SdkException(SdkErrorCode.SQL_NOT_SUPPORTED,
                "fallback-to-db is disabled or no FallbackQuery bean: " + reason);
    }

    /** 把 search_after 写入 DSL 根节点（独立小工具，避免污染 Dialect 职责）。 */
    private static final class ArrayNodeHolder {
        static void writeSearchAfter(ObjectNode root, List<Object> sortValues, ObjectMapper mapper) {
            com.fasterxml.jackson.databind.node.ArrayNode arr = root.putArray("search_after");
            sortValues.forEach(v -> arr.add(mapper.valueToTree(v)));
        }
    }
}
