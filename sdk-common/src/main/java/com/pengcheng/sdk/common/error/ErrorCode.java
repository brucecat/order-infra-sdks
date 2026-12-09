package com.pengcheng.sdk.common.error;

/**
 * 统一错误码契约。
 *
 * <p>格式：SDK-{模块编号}-{序号}，例如 SDK-004-002 表示本地消息表 SDK 的发送失败。</p>
 */
public interface ErrorCode {

    /** 完整错误码，如 SDK-004-002 */
    String code();

    /** 可展示的错误描述（不得包含堆栈或内部细节） */
    String message();

    /** 是否可重试 */
    boolean retryable();
}
