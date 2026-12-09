package com.pengcheng.sdk.search.spi;

/**
 * 【扩展点】SQL 方言与白名单转换规则。
 *
 * <p>默认实现（Stage 1）：{@code RestrictedSqlDialect}，仅支持
 * {@code = / IN / 范围 / LIKE / AND / ORDER BY / LIMIT} 子集。</p>
 */
public interface SqlDialect {

    /**
     * 判断 SQL 是否在白名单内。
     */
    boolean supports(String sql);

    /**
     * 将 SQL 转换为 ES DSL JSON。
     *
     * @param sql    受限 SQL
     * @param params 命名参数
     * @return ES DSL JSON
     */
    String toEsDsl(String sql, java.util.Map<String, Object> params);
}
