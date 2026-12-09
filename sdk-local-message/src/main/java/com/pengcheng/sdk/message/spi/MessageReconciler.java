package com.pengcheng.sdk.message.spi;

import java.time.LocalDate;

/**
 * 【扩展点】T+1 对账。
 *
 * <p>默认实现（Stage 1）：对比 DB 消息状态与下游回执，汇总异常并触发告警。</p>
 */
public interface MessageReconciler {

    /**
     * 对账报告骨架。
     */
    record Report(LocalDate date, long total, long sentButNotConsumed,
                  long dead, long stuckProcessing) {
    }

    /**
     * 对指定日期的消息执行对账，返回汇总报告。
     */
    Report reconcile(LocalDate date);
}
