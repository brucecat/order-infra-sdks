package com.pengcheng.sdk.common.error;

/**
 * 平台统一错误码枚举。
 *
 * <p>编码规则：SDK-{模块编号}-{序号}。模块编号：000 通用 / 001 Offset / 002 搜索 /
 * 003 缓存 / 004 本地消息。</p>
 */
public enum SdkErrorCode implements ErrorCode {

    CONFIG_INVALID("SDK-000-001", "SDK 配置校验失败", false),
    SQL_NOT_SUPPORTED("SDK-002-001", "SQL 不在白名单内，无法转换为 ES DSL", false),
    ES_UNAVAILABLE("SDK-002-002", "Elasticsearch 查询失败", true),
    CACHE_LOAD_FAILED("SDK-003-001", "缓存回源加载失败", true),
    MESSAGE_SEND_FAILED("SDK-004-001", "消息发送失败", true),
    MESSAGE_STORE_FAILED("SDK-004-002", "本地消息落库失败", true);

    private final String code;
    private final String message;
    private final boolean retryable;

    SdkErrorCode(String code, String message, boolean retryable) {
        this.code = code;
        this.message = message;
        this.retryable = retryable;
    }

    @Override public String code() { return code; }
    @Override public String message() { return message; }
    @Override public boolean retryable() { return retryable; }
}
