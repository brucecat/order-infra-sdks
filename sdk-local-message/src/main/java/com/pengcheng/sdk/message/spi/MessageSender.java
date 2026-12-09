package com.pengcheng.sdk.message.spi;

/**
 * 【扩展点】消息发送器。
 *
 * <p>默认实现（Stage 1）：{@code KafkaMessageSender}。</p>
 */
public interface MessageSender {

    /**
     * 发送到 MQ。失败抛异常，由上层计入 retryCount。
     */
    void send(String topic, String key, String payload);
}
