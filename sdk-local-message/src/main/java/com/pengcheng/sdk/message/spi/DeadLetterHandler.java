package com.pengcheng.sdk.message.spi;

import com.pengcheng.sdk.message.model.MessageRecord;

/**
 * 【扩展点】死信处理。
 *
 * <p>默认实现（Stage 1）：投递到 {@code order.created.dlq} 并联动告警。</p>
 */
public interface DeadLetterHandler {

    void handle(MessageRecord record, String reason);
}
