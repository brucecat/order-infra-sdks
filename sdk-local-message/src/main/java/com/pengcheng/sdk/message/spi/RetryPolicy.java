package com.pengcheng.sdk.message.spi;

/**
 * 【扩展点】重试策略。
 *
 * <p>默认实现（Stage 1）：{@code ExponentialBackoffPolicy}，最多 3 次，1s → 2s → 4s。</p>
 */
public interface RetryPolicy {

    /**
     * @return 是否还应重试
     */
    boolean shouldRetry(int retryCount, int maxRetry);

    /**
     * @return 下次重试距现在的毫秒数
     */
    long nextDelayMs(int retryCount);
}
