package com.pengcheng.sdk.search.support;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.pengcheng.sdk.common.error.SdkErrorCode;
import com.pengcheng.sdk.common.error.SdkException;
import com.pengcheng.sdk.search.spi.QueryResultMapper;

/**
 * 默认结果映射：Jackson 把 ES {@code _source} JSON 转为业务 DTO。
 *
 * <p>忽略未知字段，兼容宽表字段增减；DTO 字段与 ES 字段按驼峰名匹配。</p>
 */
public class JacksonQueryResultMapper<T> implements QueryResultMapper<T> {

    private final ObjectMapper mapper;
    private final Class<T> type;

    public JacksonQueryResultMapper(ObjectMapper mapper, Class<T> type) {
        this.mapper = mapper.copy().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
        this.type = type;
    }

    @Override
    public T map(String hitJson) {
        try {
            return mapper.readValue(hitJson, type);
        } catch (Exception e) {
            throw new SdkException(SdkErrorCode.ES_UNAVAILABLE, "map ES hit to " + type.getName() + " failed", e);
        }
    }
}
