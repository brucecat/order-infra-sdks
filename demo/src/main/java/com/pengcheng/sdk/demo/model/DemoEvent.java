package com.pengcheng.sdk.demo.model;

/**
 * SSE 推送给前端的事件。
 *
 * @param id        自增事件号
 * @param sdk       来源 SDK：offset/search/cache/message/system
 * @param type      事件类型：consume/checkpoint/invalidate/sent/retry/dead/idempotent/...
 * @param level     级别：info/success/warn/error
 * @param title     事件标题
 * @param detail    事件详情
 * @param timestamp 毫秒时间戳
 */
public record DemoEvent(long id, String sdk, String type, String level,
                        String title, String detail, long timestamp) {
}
