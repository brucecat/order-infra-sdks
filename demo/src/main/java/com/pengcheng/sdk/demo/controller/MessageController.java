package com.pengcheng.sdk.demo.controller;

import com.pengcheng.sdk.demo.common.ApiResponse;
import com.pengcheng.sdk.demo.engine.EventBus;
import com.pengcheng.sdk.demo.engine.MessageEngine;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/** SDK 4 · Local Message REST 接口。 */
@RestController
@RequestMapping("/api/message")
public class MessageController {

    private final MessageEngine engine;
    private final EventBus bus;

    public MessageController(MessageEngine engine, EventBus bus) {
        this.engine = engine;
        this.bus = bus;
    }

    @GetMapping("/list")
    public ApiResponse<List<Map<String, Object>>> list() {
        return ApiResponse.ok(engine.list());
    }

    @PostMapping("/send")
    public ApiResponse<Map<String, Object>> send(@RequestBody(required = false) SendReq req) {
        if (req == null) {
            throw new IllegalArgumentException("请求体不能为空");
        }
        return ApiResponse.ok(engine.send(req.bizType(), req.bizId(), req.topic(),
                req.payload(), req.forceFail() != null && req.forceFail(), bus));
    }

    @PostMapping("/scan")
    public ApiResponse<Map<String, Object>> scan() {
        return ApiResponse.ok(engine.scan(bus));
    }

    @PostMapping("/consume")
    public ApiResponse<Map<String, Object>> consume(@RequestBody ConsumeReq req) {
        if (req == null || req.messageId() == null) {
            throw new IllegalArgumentException("messageId 不能为空");
        }
        return ApiResponse.ok(engine.consume(req.messageId(),
                req.duplicate() != null && req.duplicate(), bus));
    }

    @GetMapping("/stats")
    public ApiResponse<Map<String, Object>> stats() {
        return ApiResponse.ok(engine.stats());
    }

    @GetMapping("/reconcile")
    public ApiResponse<Map<String, Object>> reconcile() {
        return ApiResponse.ok(engine.reconcile());
    }

    @GetMapping("/logs")
    public ApiResponse<List<Map<String, Object>>> logs() {
        return ApiResponse.ok(engine.logs());
    }

    @PostMapping("/reset")
    public ApiResponse<Void> reset() {
        engine.reset(bus);
        return ApiResponse.ok();
    }

    public record SendReq(String bizType, String bizId, String topic, String payload, Boolean forceFail) {}
    public record ConsumeReq(String messageId, Boolean duplicate) {}
}
