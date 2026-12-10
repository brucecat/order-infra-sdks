package com.pengcheng.sdk.demo.controller;

import com.pengcheng.sdk.demo.common.ApiResponse;
import com.pengcheng.sdk.demo.engine.EventBus;
import com.pengcheng.sdk.demo.engine.SearchEngine;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/** SDK 2 · Order Search REST 接口。 */
@RestController
@RequestMapping("/api/search")
public class SearchController {

    private final SearchEngine engine;
    private final EventBus bus;

    public SearchController(SearchEngine engine, EventBus bus) {
        this.engine = engine;
        this.bus = bus;
    }

    @GetMapping("/orders")
    public ApiResponse<List<Map<String, Object>>> orders() {
        return ApiResponse.ok(engine.sampleOrders());
    }

    @PostMapping("/query")
    public ApiResponse<Map<String, Object>> query(@RequestBody(required = false) QueryReq req) {
        if (req == null || req.sql() == null || req.sql().isBlank()) {
            throw new IllegalArgumentException("sql 不能为空");
        }
        return ApiResponse.ok(engine.query(req.sql(),
                req.pageSize() <= 0 ? 5 : req.pageSize(),
                req.nextToken(), req.forceFallback() != null && req.forceFallback(), bus));
    }

    @PostMapping("/explain")
    public ApiResponse<Map<String, Object>> explain(@RequestBody ExplainReq req) {
        if (req == null || req.sql() == null) {
            throw new IllegalArgumentException("sql 不能为空");
        }
        return ApiResponse.ok(engine.explain(req.sql()));
    }

    @PostMapping("/health")
    public ApiResponse<Map<String, Object>> health(@RequestBody HealthReq req) {
        boolean healthy = req == null || req.healthy() == null || req.healthy();
        return ApiResponse.ok(engine.setEsHealth(healthy, bus));
    }

    @GetMapping("/status")
    public ApiResponse<Map<String, Object>> status() {
        return ApiResponse.ok(engine.status());
    }

    public record QueryReq(String sql, int pageSize, String nextToken, Boolean forceFallback) {}
    public record ExplainReq(String sql) {}
    public record HealthReq(Boolean healthy) {}
}
