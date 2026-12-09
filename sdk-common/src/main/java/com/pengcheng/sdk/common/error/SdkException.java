package com.pengcheng.sdk.common.error;

/**
 * 所有 SDK 异常的基类。业务侧应捕获此类型并映射为友好文案，禁止直接输出堆栈。
 */
public class SdkException extends RuntimeException {

    private final ErrorCode errorCode;

    public SdkException(ErrorCode errorCode) {
        super(errorCode.message());
        this.errorCode = errorCode;
    }

    public SdkException(ErrorCode errorCode, Throwable cause) {
        super(errorCode.message(), cause);
        this.errorCode = errorCode;
    }

    /** 携带自定义明细（如具体 SQL / key），错误码仍取自 errorCode。 */
    public SdkException(ErrorCode errorCode, String detail) {
        super(errorCode.message() + ": " + detail);
        this.errorCode = errorCode;
    }

    public SdkException(ErrorCode errorCode, String detail, Throwable cause) {
        super(errorCode.message() + ": " + detail, cause);
        this.errorCode = errorCode;
    }

    public ErrorCode errorCode() {
        return errorCode;
    }

    public String code() {
        return errorCode.code();
    }

    public boolean retryable() {
        return errorCode.retryable();
    }
}
