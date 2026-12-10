package com.pengcheng.sdk.demo.common;

/** 演示服务业务异常，携带业务错误码。 */
public class DemoException extends RuntimeException {

    private final int code;

    public DemoException(int code, String message) {
        super(message);
        this.code = code;
    }

    public int code() {
        return code;
    }
}
