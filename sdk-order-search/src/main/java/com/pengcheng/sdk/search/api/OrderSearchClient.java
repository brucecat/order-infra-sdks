package com.pengcheng.sdk.search.api;

import com.pengcheng.sdk.search.model.SearchPage;

import java.util.Map;

/**
 * 【门面】订单检索入口。
 *
 * <p>Stage 1 提供默认实现：SQL → ES DSL → ES → 结果映射；不支持的 SQL 自动回退。</p>
 */
public interface OrderSearchClient {

    <T> SearchPage<T> query(String sql, Map<String, Object> params, Class<T> type);

    /**
     * 深分页续查（search_after）。
     */
    <T> SearchPage<T> queryNext(String nextToken, Class<T> type);
}
