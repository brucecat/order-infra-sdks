package com.pengcheng.sdk.message.support;

import com.pengcheng.sdk.common.util.DurationUtil;
import com.pengcheng.sdk.message.autoconfigure.LocalMessageProperties;
import com.pengcheng.sdk.message.spi.ConsumerIdempotencyGuard;

import java.time.Duration;
import java.util.function.Supplier;

/**
 * 消费端幂等执行器（业务可直接调用，或由 AOP 拦截调用）。
 *
 * <p>封装 PROCESSING / DONE 两阶段：acquire → 业务 → markDone；失败 release。
 * 业务零侵入地获得幂等能力。</p>
 */
public class IdempotentExecutor {

    private final ConsumerIdempotencyGuard guard;
    private final LocalMessageProperties properties;
    private final Duration processingTtl;
    private final Duration doneTtl;

    public IdempotentExecutor(ConsumerIdempotencyGuard guard, LocalMessageProperties properties) {
        this.guard = guard;
        this.properties = properties;
        this.processingTtl = DurationUtil.parse(properties.getConsumerProcessingTtl());
        this.doneTtl = DurationUtil.parse(properties.getConsumerDoneTtl());
    }

    /** 执行结果。 */
    public enum Outcome { EXECUTED, SKIP_DONE, SKIP_IN_FLIGHT }

    /**
     * 在幂等保护下执行业务。
     *
     * @return EXECUTED 表示本次真正执行了业务；SKIP_* 表示跳过
     */
    public Outcome execute(String topic, String messageId, Runnable business) {
        if (!properties.isConsumerIdempotencyEnabled()) {
            business.run();
            return Outcome.EXECUTED;
        }
        ConsumerIdempotencyGuard.Decision decision = guard.acquire(topic, messageId, processingTtl);
        return switch (decision) {
            case SKIP_DONE -> Outcome.SKIP_DONE;
            case SKIP_IN_FLIGHT -> Outcome.SKIP_IN_FLIGHT;
            case PROCESS -> {
                try {
                    business.run();
                    guard.markDone(topic, messageId, doneTtl);
                } catch (RuntimeException e) {
                    guard.release(topic, messageId);
                    throw e;
                }
                yield Outcome.EXECUTED;
            }
        };
    }

    /** 带返回值的版本。 */
    public <V> V execute(String topic, String messageId, Supplier<V> business) {
        if (!properties.isConsumerIdempotencyEnabled()) {
            return business.get();
        }
        ConsumerIdempotencyGuard.Decision decision = guard.acquire(topic, messageId, processingTtl);
        switch (decision) {
            case SKIP_DONE, SKIP_IN_FLIGHT -> {
                return null;
            }
            case PROCESS -> {
                try {
                    V result = business.get();
                    guard.markDone(topic, messageId, doneTtl);
                    return result;
                } catch (RuntimeException e) {
                    guard.release(topic, messageId);
                    throw e;
                }
            }
            default -> throw new IllegalStateException("unexpected decision: " + decision);
        }
    }
}
