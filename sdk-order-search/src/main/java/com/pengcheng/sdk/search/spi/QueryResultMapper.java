package com.pengcheng.sdk.search.spi;

/**
 * 【扩展点】ES 命中结果 → 业务 DTO 映射。
 *
 * @param <T> 业务 DTO 类型
 */
public interface QueryResultMapper<T> {

    /**
     * @param hitJson ES _source JSON
     * @return 业务 DTO
     */
    T map(String hitJson);
}
