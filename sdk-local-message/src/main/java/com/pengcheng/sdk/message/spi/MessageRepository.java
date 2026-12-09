package com.pengcheng.sdk.message.spi;

import com.pengcheng.sdk.message.model.MessageRecord;

import java.util.List;

/**
 * 【扩展点】消息表仓储。
 *
 * <p>默认实现（Stage 1）：{@code JdbcMessageRepository}。
 * 消息表须与业务表同库，才能共享事务。</p>
 */
public interface MessageRepository {

    /**
     * 事务内插入消息（由 LocalMessageTemplate 调用）。
     */
    void insert(MessageRecord record);

    /**
     * 扫描待发送且已到重试时间的消息。
     */
    List<MessageRecord> scanPending(java.time.LocalDateTime now, int limit);

    /**
     * CAS 抢占：PENDING → PROCESSING。返回是否抢占成功（防多实例重复发送）。
     */
    boolean claimProcessing(Long messageId, String expectedStatus);

    /**
     * 更新发送结果状态。
     */
    void updateStatus(Long messageId, String status, int retryCount,
                      java.time.LocalDateTime nextRetryTime);

    /**
     * 扫描指定日期创建的消息（T+1 对账用）。
     */
    List<MessageRecord> scanByDate(java.time.LocalDate date);
}
