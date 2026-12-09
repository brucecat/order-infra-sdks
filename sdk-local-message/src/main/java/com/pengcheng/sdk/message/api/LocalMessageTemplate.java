package com.pengcheng.sdk.message.api;

import java.util.Map;

/**
 * 【门面】本地消息落库入口。
 *
 * <p>Stage 1 提供默认实现：在调用方 {@code @Transactional} 事务内插入 PENDING 消息。</p>
 */
public interface LocalMessageTemplate {

    /**
     * 在业务事务内落消息。
     *
     * @param bizType  业务类型，如 ORDER_CREATED
     * @param bizId    业务主键，如 orderId
     * @param topic    目标 Topic
     * @param payload  消息体
     */
    void sendInTx(String bizType, String bizId, String topic, Map<String, Object> payload);
}
