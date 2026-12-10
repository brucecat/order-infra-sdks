package com.pengcheng.sdk.demo.controller;

import com.pengcheng.sdk.demo.common.ApiResponse;
import com.pengcheng.sdk.demo.engine.CacheEngine;
import com.pengcheng.sdk.demo.engine.EventBus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/** SDK 3 · Cache 两级缓存 REST 接口。 */
@RestController
@RequestMapping("/api/cache")
public class CacheController {

    private final CacheEngine engine;
    private final EventBus bus;

    public CacheController(CacheEngine engine, EventBus bus) {
        this.engine = engine;
        this.bus = bus;
    }

    @GetMapping("/get")
    public ApiResponse<Map<String, Object>> get(@RequestParam String key) {
        return ApiResponse.ok(engine.get(key, bus));
    }

    @PostMapping("/invalidate")
    public ApiResponse<Map<String, Object>> invalidate(@RequestBody InvalidateReq req) {
        if (req == null) {
            throw new IllegalArgumentException("请求体不能为空");
        }
        return ApiResponse.ok(engine.invalidate(req.key(), req.table(), req.pk(),
                req.pos(), req.source(), bus));
    }

    @GetMapping("/stats")
    public ApiResponse<Map<String, Object>> stats() {
        return ApiResponse.ok(engine.stats());
    }

    @GetMapping("/entries")
    public ApiResponse<List<Map<String, Object>>> entries() {
        return ApiResponse.ok(engine.entries());
    }

    @GetMapping("/events")
    public ApiResponse<List<Map<String, Object>>> events() {
        return ApiResponse.ok(engine.events());
    }

    @PostMapping("/reset")
    public ApiResponse<Void> reset() {
        engine.reset(bus);
        return ApiResponse.ok();
    }

    public record InvalidateReq(String key, String table, String pk, long pos, String source) {}
}
