package com.pengcheng.sdk.offset.support;

import com.pengcheng.sdk.offset.model.OffsetPosition;
import com.pengcheng.sdk.offset.spi.CommitPolicy;

/**
 * 默认提交策略：业务处理成功即推进游标。
 *
 * <p>失败不推进——重启后从 {@code safe} 进度重放，由业务幂等兜底。</p>
 */
public class BusinessSuccessCommitPolicy implements CommitPolicy {

    @Override
    public boolean shouldCommit(OffsetPosition position, boolean processingSuccess) {
        return processingSuccess;
    }
}
