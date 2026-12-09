package com.pengcheng.sdk.offset.spi;

/**
 * 【扩展点】消费者启停控制。
 *
 * <p>默认实现（Stage 1）：{@code KafkaPauseController} —— 调用 Kafka 原生
 * {@code consumer.pause()} 暂停拉取，但<b>保持 poll() 循环以维持心跳</b>，避免触发 rebalance；
 * 统一进度追平水位线后调用 {@code consumer.resume()} 恢复。</p>
 */
public interface ConsumerPauseController {

    /**
     * 暂停指定分区的拉取（保持心跳）。
     */
    void pause(String topic, int partition, String group);

    /**
     * 恢复拉取。
     */
    void resume(String topic, int partition, String group);

    /**
     * 维持心跳的一次 poll（暂停期间按配置间隔调用）。
     */
    void heartbeatPoll();
}
