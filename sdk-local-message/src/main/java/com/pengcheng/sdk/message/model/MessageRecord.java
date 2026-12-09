package com.pengcheng.sdk.message.model;

/**
 * 本地消息表记录骨架（字段与方案文档 04 一致）。
 *
 * <p>Stage 1 起映射为 JDBC / MyBatis 实体。</p>
 */
public record MessageRecord(
        Long id,
        String bizType,
        String bizId,
        String topic,
        String payload,
        String status,
        int retryCount,
        java.time.LocalDateTime nextRetryTime,
        java.time.LocalDateTime createdAt,
        java.time.LocalDateTime updatedAt
) {
}
