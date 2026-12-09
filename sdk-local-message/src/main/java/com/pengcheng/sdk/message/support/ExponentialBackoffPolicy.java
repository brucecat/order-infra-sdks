package com.pengcheng.sdk.message.support;

import com.pengcheng.sdk.message.spi.RetryPolicy;

/**
 * 指数退避策略：1s → 2s → 4s，最多 maxRetry 次。
 *
 * <p>{@code nextDelayMs(retryCount)} 中 retryCount 表示"已失败次数"，
 * 第 1 次失败后等待 base*2^0，第 2 次失败后等待 base*2^1，以此类推。</p>
 */
public class ExponentialBackoffPolicy implements RetryPolicy {

    private final long baseMs;

    public ExponentialBackoffPolicy(long baseMs) {
        if (baseMs <= 0) {
            throw new IllegalArgumentException("backoff base must be positive");
        }
        this.baseMs = baseMs;
    }

    @Override
    public boolean shouldRetry(int retryCount, int maxRetry) {
        return retryCount < maxRetry;
    }

    @Override
    public long nextDelayMs(int retryCount) {
        int exponent = Math.max(0, retryCount - 1);
        // 封顶 5 分钟，避免长尾
        return Math.min(baseMs * (1L << Math.min(exponent, 9)), 5 * 60 * 1000L);
    }
}
