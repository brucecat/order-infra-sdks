package com.pengcheng.sdk.message.support;

import com.pengcheng.sdk.message.spi.MessageSender;
import org.springframework.kafka.core.KafkaTemplate;

/**
 * 默认消息发送器：KafkaTemplate 同步发送。
 *
 * <p>发送失败抛异常，由扫描引擎计入 retryCount。</p>
 */
public class KafkaMessageSender implements MessageSender {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public KafkaMessageSender(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @Override
    public void send(String topic, String key, String payload) {
        try {
            kafkaTemplate.send(topic, key, payload).get();
        } catch (Exception e) {
            throw new IllegalStateException("send message to " + topic + " failed", e);
        }
    }
}
