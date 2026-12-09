package com.pengcheng.sdk.message.engine;

import com.pengcheng.sdk.message.autoconfigure.LocalMessageProperties;
import com.pengcheng.sdk.message.model.MessageRecord;
import com.pengcheng.sdk.message.spi.DeadLetterHandler;
import com.pengcheng.sdk.message.spi.MessageRepository;
import com.pengcheng.sdk.message.spi.MessageSender;
import com.pengcheng.sdk.message.spi.RetryPolicy;
import com.pengcheng.sdk.message.support.JdbcMessageRepository;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 扫描发送引擎（由 XxlJob Handler 触发）。
 *
 * <p>流程：扫描 PENDING → CAS 抢占 PROCESSING → 发送 →
 * 成功置 SENT / 失败退避重试 / 超限进死信+告警。
 * 另有 PROCESSING 超时回收，防止实例宕机导致消息永久卡住。</p>
 */
public class MessageScanEngine {

    private final MessageRepository repository;
    private final MessageSender sender;
    private final RetryPolicy retryPolicy;
    private final DeadLetterHandler deadLetterHandler;
    private final LocalMessageProperties properties;

    public MessageScanEngine(MessageRepository repository, MessageSender sender, RetryPolicy retryPolicy,
                             DeadLetterHandler deadLetterHandler, LocalMessageProperties properties) {
        this.repository = repository;
        this.sender = sender;
        this.retryPolicy = retryPolicy;
        this.deadLetterHandler = deadLetterHandler;
        this.properties = properties;
    }

    /** 扫描并发送一轮，返回成功发送条数。 */
    public int scanAndSend() {
        LocalDateTime now = LocalDateTime.now();
        List<MessageRecord> pending = repository.scanPending(now, properties.getScanBatchSize());
        int sent = 0;
        for (MessageRecord record : pending) {
            // CAS 抢占，防多实例重复发送
            if (!repository.claimProcessing(record.id(), "PENDING")) {
                continue;
            }
            try {
                sender.send(record.topic(), record.bizId(), record.payload());
                repository.updateStatus(record.id(), "SENT", record.retryCount(), null);
                sent++;
            } catch (Exception e) {
                int nextRetry = record.retryCount() + 1;
                if (retryPolicy.shouldRetry(nextRetry, properties.getMaxRetry())) {
                    LocalDateTime nextTime = now.plusNanos(retryPolicy.nextDelayMs(nextRetry) * 1_000_000L);
                    repository.updateStatus(record.id(), "PENDING", nextRetry, nextTime);
                } else {
                    repository.updateStatus(record.id(), "DEAD", nextRetry, null);
                    deadLetterHandler.handle(record, "send failed after " + properties.getMaxRetry() + " retries: "
                            + e.getMessage());
                }
            }
        }
        return sent;
    }

    /** 回收超时 PROCESSING 消息。 */
    public int recycleStuck() {
        if (repository instanceof JdbcMessageRepository jdbc) {
            return jdbc.recycleStuckProcessing(properties.getProcessingTimeoutMin(), LocalDateTime.now());
        }
        return 0;
    }
}
