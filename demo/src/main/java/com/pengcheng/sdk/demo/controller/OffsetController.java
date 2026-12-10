package com.pengcheng.sdk.demo.controller;

import com.pengcheng.sdk.demo.common.ApiResponse;
import com.pengcheng.sdk.demo.engine.EventBus;
import com.pengcheng.sdk.demo.engine.OffsetEngine;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/** SDK 1 · Kafka Offset 治理 REST 接口。 */
@RestController
@RequestMapping("/api/offset")
public class OffsetController {

    private final OffsetEngine engine;
    private final EventBus bus;

    public OffsetController(OffsetEngine engine, EventBus bus) {
        this.engine = engine;
        this.bus = bus;
    }

    @GetMapping("/snapshot")
    public ApiResponse<Map<String, Object>> snapshot(
            @RequestParam(defaultValue = "order.paid") String topic,
            @RequestParam(defaultValue = "0") int partition) {
        return ApiResponse.ok(engine.snapshot());
    }

    @PostMapping("/consume")
    public ApiResponse<Map<String, Object>> consume(@RequestBody(required = false) ConsumeReq req) {
        int count = req == null || req.count() <= 0 ? 1 : req.count();
        return ApiResponse.ok(engine.consume(count, bus));
    }

    @PostMapping("/reset-cursor")
    public ApiResponse<Map<String, Object>> reset(@RequestBody ResetReq req) {
        if (req == null) {
            throw new IllegalArgumentException("请求体不能为空");
        }
        return ApiResponse.ok(engine.resetCursor(req.group(), req.offset(), bus));
    }

    @PostMapping("/reset")
    public ApiResponse<Void> resetAll() {
        engine.resetAll(bus);
        return ApiResponse.ok();
    }

    public record ConsumeReq(int count) {}
    public record ResetReq(String group, long offset) {}
}
