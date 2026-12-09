package com.pengcheng.sdk.search.spi;

import com.pengcheng.sdk.search.model.SearchPage;

/**
 * 【扩展点】SQL 不在白名单或 ES 不可用时的回退查询。
 *
 * <p>使用方实现为「回源主表」的 Repository；未实现且 fallback-to-db=true 时抛出明确异常。</p>
 */
public interface FallbackQuery {

    <T> SearchPage<T> query(String sql, java.util.Map<String, Object> params, Class<T> type);
}
