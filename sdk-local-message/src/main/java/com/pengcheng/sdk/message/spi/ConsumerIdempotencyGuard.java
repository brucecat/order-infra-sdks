package com.pengcheng.sdk.message.spi;

import java.time.Duration;

/**
 * 【扩展点】消费端 Redis 幂等守卫。
 *
 * <p>生产端的本地消息表保证「消息最终送达」，但重试 / rebalance / 崩溃恢复必然重复投递。
 * 本接口在业务处理前做两阶段判定：</p>
 * <ol>
 *   <li>{@code PROCESSING}（短 TTL）：已占用则跳过，TTL 到期后可重放；</li>
 *   <li>{@code DONE}（长 TTL）：已完成则直接 ack，不再执行业务。</li>
 * </ol>
 *
 * <p>默认实现（Stage 1）：{@code RedisIdempotencyGuard}。
 * Key 规则：{@code {prefix}:{topic}:{messageId}}，messageId 为消息表主键。</p>
 */
public interface ConsumerIdempotencyGuard {

    /** 判定结果。 */
    enum Decision {
        /** 未处理过，可以执行业务 */
        PROCESS,
        /** 已处理完成（DONE），直接 ack */
        SKIP_DONE,
        /** 其他实例正在处理（PROCESSING），本轮跳过 */
        SKIP_IN_FLIGHT
    }

    /**
     * 前置判定并占位。返回 PROCESS 时调用方应执行业务并在成功后调用 {@link #markDone}。
     */
    Decision acquire(String topic, String messageId, Duration processingTtl);

    /**
     * 业务成功后标记为已完成。
     */
    void markDone(String topic, String messageId, Duration doneTtl);

    /**
     * 业务失败后释放占位，使消息可立即重投（可选，依赖短 TTL 兜底）。
     */
    void release(String topic, String messageId);
}
