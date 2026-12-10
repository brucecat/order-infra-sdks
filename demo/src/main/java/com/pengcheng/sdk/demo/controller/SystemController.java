package com.pengcheng.sdk.demo.controller;

import com.pengcheng.sdk.demo.common.ApiResponse;
import com.pengcheng.sdk.demo.engine.CacheEngine;
import com.pengcheng.sdk.demo.engine.EventBus;
import com.pengcheng.sdk.demo.engine.MessageEngine;
import com.pengcheng.sdk.demo.engine.OffsetEngine;
import com.pengcheng.sdk.demo.engine.SearchEngine;
import com.pengcheng.sdk.demo.model.DemoEvent;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** 系统级接口：健康检查、总览、事件流。 */
@RestController
@RequestMapping("/api")
public class SystemController {

    private final EventBus bus;
    private final OffsetEngine offsetEngine;
    private final SearchEngine searchEngine;
    private final CacheEngine cacheEngine;
    private final MessageEngine messageEngine;
    private final long startedAt = System.currentTimeMillis();

    public SystemController(EventBus bus, OffsetEngine offsetEngine, SearchEngine searchEngine,
                            CacheEngine cacheEngine, MessageEngine messageEngine) {
        this.bus = bus;
        this.offsetEngine = offsetEngine;
        this.searchEngine = searchEngine;
        this.cacheEngine = cacheEngine;
        this.messageEngine = messageEngine;
    }

    @GetMapping("/health")
    public ApiResponse<Map<String, Object>> health() {
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("status", "UP");
        r.put("service", "sdk-demo");
        r.put("version", "1.0.0");
        r.put("mode", "in-memory (无外部基础设施依赖)");
        r.put("uptimeSec", (System.currentTimeMillis() - startedAt) / 1000);
        return ApiResponse.ok(r);
    }

    @GetMapping("/overview")
    public ApiResponse<Map<String, Object>> overview() {
        Map<String, Object> r = new LinkedHashMap<>();
        Map<String, Object> offset = offsetEngine.snapshot();
        Map<String, Object> search = searchEngine.status();
        Map<String, Object> cache = cacheEngine.stats();
        Map<String, Object> msg = messageEngine.stats();

        List<Map<String, Object>> sdks = new ArrayList<>();
        sdks.add(sdk("offset", "Kafka Offset", "消费位点治理", offset.get("aligned") != null && (Boolean) offset.get("aligned"),
                "safe=" + offset.get("safe") + " / wm=" + offset.get("watermark")));
        sdks.add(sdk("search", "Order Search", "订单毫秒级检索", (Boolean) search.get("esHealthy"),
                "文档 " + search.get("documentCount")));
        sdks.add(sdk("cache", "Cache", "两级缓存一致性", true, "命中率 " + cache.get("hitRate") + "%"));
        sdks.add(sdk("message", "Local Message", "本地消息表", (Long) msg.get("dead") == 0,
                "消息 " + msg.get("total") + " 条"));

        r.put("sdks", sdks);
        r.put("offset", Map.of("safe", offset.get("safe"), "watermark", offset.get("watermark"),
                "aligned", offset.get("aligned"), "consumed", offset.get("totalConsumed")));
        r.put("search", search);
        r.put("cache", Map.of("hitRate", cache.get("hitRate"), "l1Size", cache.get("l1Size"), "l2Size", cache.get("l2Size")));
        r.put("message", msg);
        r.put("lastEvents", events(8));
        return ApiResponse.ok(r);
    }

    private Map<String, Object> sdk(String id, String name, String desc, boolean healthy, String metric) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("name", name);
        m.put("description", desc);
        m.put("healthy", healthy);
        m.put("metric", metric);
        return m;
    }

    @GetMapping("/events")
    public ApiResponse<List<DemoEvent>> events() {
        return ApiResponse.ok(events(50));
    }

    private List<DemoEvent> events(int limit) {
        List<DemoEvent> all = bus.history();
        int from = Math.max(0, all.size() - limit);
        List<DemoEvent> result = new ArrayList<>(all.subList(from, all.size()));
        java.util.Collections.reverse(result);
        return result;
    }

    @GetMapping(value = "/events/stream", produces = "text/event-stream")
    public SseEmitter stream() {
        return bus.subscribe();
    }
}
