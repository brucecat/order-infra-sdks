package com.pengcheng.sdk.message;

import com.pengcheng.sdk.message.autoconfigure.LocalMessageProperties;
import com.pengcheng.sdk.message.model.MessageRecord;
import com.pengcheng.sdk.message.spi.AlarmNotifier;
import com.pengcheng.sdk.message.spi.MessageReconciler;
import com.pengcheng.sdk.message.spi.MessageRepository;
import com.pengcheng.sdk.message.support.DefaultMessageReconciler;
import com.pengcheng.sdk.message.support.ExponentialBackoffPolicy;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/** SDK4 纯逻辑测试：退避策略 + T+1 对账汇总，不依赖 DB/Redis/Kafka。 */
class MessageLogicTest {

    @Test
    void exponentialBackoff() {
        ExponentialBackoffPolicy policy = new ExponentialBackoffPolicy(1000);
        assertTrue(policy.shouldRetry(0, 3));
        assertTrue(policy.shouldRetry(2, 3));
        assertFalse(policy.shouldRetry(3, 3));
        assertFalse(policy.shouldRetry(5, 3));
        assertEquals(1000, policy.nextDelayMs(1));
        assertEquals(2000, policy.nextDelayMs(2));
        assertEquals(4000, policy.nextDelayMs(3));
        assertEquals(8000, policy.nextDelayMs(4));
    }

    @Test
    void reconcileSummarizesAndAlarms() {
        LocalDate date = LocalDate.of(2026, 12, 8);
        LocalDateTime t = date.atTime(10, 0);
        MessageRepository repo = new MessageRepository() {
            public void insert(MessageRecord r) {}
            public List<MessageRecord> scanPending(LocalDateTime now, int limit) { return List.of(); }
            public boolean claimProcessing(Long id, String expected) { return true; }
            public void updateStatus(Long id, String s, int c, LocalDateTime n) {}
            public List<MessageRecord> scanByDate(LocalDate d) {
                return List.of(
                        rec(1L, "SENT"), rec(2L, "SENT"), rec(3L, "DEAD"),
                        rec(4L, "PROCESSING"), rec(5L, "SENT"));
            }
        };
        final Map<String, Object>[] alarm = new Map[]{null};
        AlarmNotifier notifier = (type, payload) -> alarm[0] = payload;
        LocalMessageProperties props = new LocalMessageProperties();

        DefaultMessageReconciler reconciler = new DefaultMessageReconciler(repo, notifier, props);
        MessageReconciler.Report report = reconciler.reconcile(date);

        assertEquals(date, report.date());
        assertEquals(5, report.total());
        assertEquals(3, report.sentButNotConsumed());
        assertEquals(1, report.dead());
        assertEquals(1, report.stuckProcessing());
        assertNotNull(alarm[0], "异常>0 应触发告警");
        // 异常 = DEAD(1) + PROCESSING 卡住(1)；SENT 是正常终态不计入
        assertEquals(2L, alarm[0].get("abnormal"));
    }

    @Test
    void reconcileNoAlarmWhenClean() {
        LocalDate date = LocalDate.of(2026, 12, 8);
        MessageRepository repo = new MessageRepository() {
            public void insert(MessageRecord r) {}
            public List<MessageRecord> scanPending(LocalDateTime n, int l) { return List.of(); }
            public boolean claimProcessing(Long id, String e) { return true; }
            public void updateStatus(Long id, String s, int c, LocalDateTime n) {}
            public List<MessageRecord> scanByDate(LocalDate d) {
                return List.of(rec(1L, "SENT"));
            }
        };
        final boolean[] alarmed = {false};
        AlarmNotifier notifier = (type, payload) -> alarmed[0] = true;
        MessageReconciler.Report report = new DefaultMessageReconciler(repo, notifier, new LocalMessageProperties())
                .reconcile(date);
        assertEquals(0, report.dead());
        assertFalse(alarmed[0], "无异常不应告警");
    }

    private static MessageRecord rec(Long id, String status) {
        return new MessageRecord(id, "ORDER_CREATED", "ORD-1", "order.created",
                "{}", status, 0, null,
                LocalDate.of(2026, 12, 8).atStartOfDay(), null);
    }
}
