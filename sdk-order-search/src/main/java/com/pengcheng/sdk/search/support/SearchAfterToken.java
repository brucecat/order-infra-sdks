package com.pengcheng.sdk.search.support;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.pengcheng.sdk.common.error.SdkErrorCode;
import com.pengcheng.sdk.common.error.SdkException;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Map;

/**
 * search_after 深分页游标编解码：把 DSL + 上一页 sort 值打包成 Base64URL token。
 *
 * <p>token 不存服务端状态，天然支持水平扩展；解码失败抛明确异常，避免把畸形游标打到 ES。</p>
 */
public final class SearchAfterToken {

    private final ObjectMapper mapper;

    public SearchAfterToken(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    public String encode(String dslJson, java.util.List<Object> sortValues) {
        try {
            Map<String, Object> payload = Map.of("dsl", dslJson, "sort", sortValues);
            byte[] json = mapper.writeValueAsBytes(payload);
            return Base64.getUrlEncoder().withoutPadding().encodeToString(json);
        } catch (Exception e) {
            throw new SdkException(SdkErrorCode.ES_UNAVAILABLE, "encode search_after token failed", e);
        }
    }

    public Payload decode(String token) {
        try {
            byte[] json = Base64.getUrlDecoder().decode(token);
            Map<String, Object> payload = mapper.readValue(json, new TypeReference<>() {});
            Object dsl = payload.get("dsl");
            @SuppressWarnings("unchecked")
            java.util.List<Object> sort = (java.util.List<Object>) payload.get("sort");
            if (dsl == null || sort == null) {
                throw new IllegalArgumentException("missing dsl/sort in token");
            }
            return new Payload(dsl.toString(), sort);
        } catch (Exception e) {
            throw new SdkException(SdkErrorCode.ES_UNAVAILABLE, "invalid search_after token", e);
        }
    }

    /** 游标载荷。 */
    public record Payload(String dslJson, java.util.List<Object> sortValues) {}
}
