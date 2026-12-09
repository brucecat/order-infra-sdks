package com.pengcheng.sdk.offset.spi;

/**
 * 【扩展点】业务事件处理器。
 *
 * <p>由业务侧实现并按 orderId 保证幂等。SDK 只负责位点，不承诺恰好一次语义。</p>
 *
 * @param <T> 事件类型
 */
public interface OrderEventHandler<T> {

    /**
     * 处理消息。抛出任何异常均视为处理失败，SDK 不推进位点。
     */
    void handle(T event);
}
