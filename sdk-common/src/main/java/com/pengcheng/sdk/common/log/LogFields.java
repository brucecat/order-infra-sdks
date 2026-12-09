package com.pengcheng.sdk.common.log;

/**
 * 结构化日志固定字段。所有 SDK 的日志必须携带 traceId / orderId / sdk / event 四个字段。
 * 禁止记录密码、令牌与完整消息体。
 */
public final class LogFields {

    private LogFields() {
    }

    public static final String TRACE_ID = "traceId";
    public static final String ORDER_ID = "orderId";
    public static final String SDK = "sdk";
    public static final String EVENT = "event";
    public static final String TOPIC = "topic";
    public static final String PARTITION = "partition";
    public static final String OFFSET = "offset";
    public static final String ATTEMPT = "attempt";
    public static final String MAX_ATTEMPT = "maxAttempt";
}
