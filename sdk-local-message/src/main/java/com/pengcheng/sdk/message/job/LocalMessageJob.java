package com.pengcheng.sdk.message.job;

import com.pengcheng.sdk.message.engine.MessageScanEngine;
import com.pengcheng.sdk.message.spi.MessageReconciler;
import com.xxl.job.core.context.XxlJobHelper;
import com.xxl.job.core.handler.annotation.XxlJob;

import java.time.LocalDate;

/**
 * XxlJob 任务处理器：扫描发送 + T+1 对账 + PROCESSING 超时回收。
 *
 * <p>JobHandler 名称需在 XxlJob Admin 中配置一致：
 * <ul>
 *   <li>{@code scanPendingMessages} — 每 10s 扫描待发送消息</li>
 *   <li>{@code reconcileMessages} — 每天 02:00 对账前一天消息</li>
 * </ul>
 */
public class LocalMessageJob {

    private final MessageScanEngine scanEngine;
    private final MessageReconciler reconciler;

    public LocalMessageJob(MessageScanEngine scanEngine, MessageReconciler reconciler) {
        this.scanEngine = scanEngine;
        this.reconciler = reconciler;
    }

    @XxlJob("scanPendingMessages")
    public void scanPendingMessages() {
        try {
            int recycled = scanEngine.recycleStuck();
            int sent = scanEngine.scanAndSend();
            XxlJobHelper.log("scan done: sent={}, recycled={}", sent, recycled);
        } catch (Exception e) {
            XxlJobHelper.log("scan failed: " + e.getMessage());
            XxlJobHelper.handleFail(e.getMessage());
        }
    }

    @XxlJob("reconcileMessages")
    public void reconcileMessages() {
        try {
            LocalDate yesterday = LocalDate.now().minusDays(1);
            MessageReconciler.Report report = reconciler.reconcile(yesterday);
            XxlJobHelper.log("reconcile {}: total={}, notConsumed={}, dead={}, stuck={}",
                    report.date(), report.total(), report.sentButNotConsumed(),
                    report.dead(), report.stuckProcessing());
        } catch (Exception e) {
            XxlJobHelper.log("reconcile failed: " + e.getMessage());
            XxlJobHelper.handleFail(e.getMessage());
        }
    }
}
