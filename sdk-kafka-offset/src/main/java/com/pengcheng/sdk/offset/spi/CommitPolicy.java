package com.pengcheng.sdk.offset.spi;

import com.pengcheng.sdk.offset.model.OffsetPosition;

/**
 * 【扩展点】提交策略。
 *
 * <p>默认实现（Stage 1）：业务处理成功即同步提交。
 * 使用方可实现批量提交或按时间窗口提交以换取吞吐。</p>
 */
public interface CommitPolicy {

    /**
     * @param position          当前消息位点
     * @param processingSuccess 业务处理是否成功
     * @return 是否推进位点
     */
    boolean shouldCommit(OffsetPosition position, boolean processingSuccess);
}
