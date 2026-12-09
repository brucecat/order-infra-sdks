package com.pengcheng.sdk.search.support;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.pengcheng.sdk.common.error.SdkErrorCode;
import com.pengcheng.sdk.common.error.SdkException;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/**
 * ES REST 网关：用 JDK 内置 HttpClient 调 {@code /{index}/_search}，不依赖 elasticsearch-java 客户端。
 *
 * <p>好处：不受客户端版本限制，可直连 8.x / 9.x 服务端（当前环境 8.15.2）。
 * 仅用 JSON 字符串交互，保持 SDK 轻量。</p>
 */
public class EsRestGateway {

    private final HttpClient http;
    private final String searchUrl;
    private final ObjectMapper mapper;

    public EsRestGateway(String esHosts, String index, ObjectMapper mapper) {
        this.mapper = mapper;
        String host = esHosts.split(",")[0].trim();
        if (!host.startsWith("http")) {
            host = "http://" + host;
        }
        this.searchUrl = host + "/" + index + "/_search";
        this.http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
    }

    /** 执行检索，返回 ES 原始响应 JSON 树。 */
    public JsonNode search(String dslJson) {
        try {
            HttpRequest req = HttpRequest.newBuilder(URI.create(searchUrl))
                    .header("Content-Type", "application/json")
                    .timeout(Duration.ofSeconds(5))
                    .POST(HttpRequest.BodyPublishers.ofString(dslJson))
                    .build();
            HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() / 100 != 2) {
                throw new SdkException(SdkErrorCode.ES_UNAVAILABLE,
                        "ES search failed with HTTP " + resp.statusCode() + ": " + resp.body());
            }
            return mapper.readTree(resp.body());
        } catch (SdkException e) {
            throw e;
        } catch (Exception e) {
            throw new SdkException(SdkErrorCode.ES_UNAVAILABLE, "ES search failed", e);
        }
    }
}
