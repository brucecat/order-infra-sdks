package com.pengcheng.sdk.message.support;

import com.pengcheng.sdk.message.autoconfigure.LocalMessageProperties;
import com.pengcheng.sdk.message.model.MessageRecord;
import com.pengcheng.sdk.message.spi.AlarmNotifier;
import com.pengcheng.sdk.message.spi.MessageReconciler;
import com.pengcheng.sdk.message.spi.MessageRepository;

import java.time.LocalDate;
import java.util.List;
import java.util.Map;

/**
 * T+1 对账默认实现。
 *
 * <p>扫描指定日期创建的消息，按状态汇总异常：SENT 未消费、DEAD、卡住的 PROCESSING。
 * 若异常数 > 0，向 alarm.topic 发一条结构化对账告警（模拟人工告警）。
 * 对账本身幂等：重复执行统计结果一致，不修改消息状态。</p>
 */
public class DefaultMessageReconciler implements MessageReconciler {

    private final MessageRepository repository;
    private final AlarmNotifier alarmNotifier;
    private final LocalMessageProperties properties;

    public DefaultMessageReconciler(MessageRepository repository, AlarmNotifier alarmNotifier,
                                    LocalMessageProperties properties) {
        this.repository = repository;
        this.alarmNotifier = alarmNotifier;
        this.properties = properties;
    }

    @Override
    public Report reconcile(LocalDate date) {
        List<MessageRecord> records = repository.scanByDate(date);
        long total = records.size();
        long sentButNotConsumed = records.stream()
                .filter(r -> "SENT".equals(r.status())).count();
        long dead = records.stream()
                .filter(r -> "DEAD".equals(r.status())).count();
        long stuck = records.stream()
                .filter(r -> "PROCESSING".equals(r.status())).count();

        Report report = new Report(date, total, sentButNotConsumed, dead, stuck);

        // SENT 是发送成功的正常终态（SDK 无下游回执源，不能据此判定未消费）；
        // 真正的异常是 DEAD 与卡住的 PROCESSING。
        long abnormal = dead + stuck;
        if (abnormal > 0) {
            alarmNotifier.alarm("LOCAL_MESSAGE_RECONCILE", Map.of(
                    "reconcileDate", date.toString(),
                    "total", total,
                    "sentButNotConsumed", sentButNotConsumed,
                    "dead", dead,
                    "stuckProcessing", stuck,
                    "abnormal", abnormal));
        }
        return report;
    }
}
