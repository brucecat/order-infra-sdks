package com.pengcheng.sdk.message.support;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pengcheng.sdk.message.autoconfigure.LocalMessageProperties;
import com.pengcheng.sdk.message.model.MessageRecord;
import com.pengcheng.sdk.message.spi.AlarmNotifier;
import com.pengcheng.sdk.message.spi.DeadLetterHandler;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 死信处理默认实现：投递到 {@code order.created.dlq} 并联动告警。
 */
public class KafkaDeadLetterHandler implements DeadLetterHandler {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper mapper;
    private final LocalMessageProperties properties;
    private final AlarmNotifier alarmNotifier;

    public KafkaDeadLetterHandler(KafkaTemplate<String, String> kafkaTemplate, ObjectMapper mapper,
                                  LocalMessageProperties properties, AlarmNotifier alarmNotifier) {
        this.kafkaTemplate = kafkaTemplate;
        this.mapper = mapper;
        this.properties = properties;
        this.alarmNotifier = alarmNotifier;
    }

    @Override
    public void handle(MessageRecord record, String reason) {
        try {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("messageId", record.id());
            body.put("bizType", record.bizType());
            body.put("bizId", record.bizId());
            body.put("topic", record.topic());
            body.put("payload", record.payload());
            body.put("reason", reason);
            kafkaTemplate.send(properties.getDeadLetterTopic(),
                    String.valueOf(record.id()), mapper.writeValueAsString(body));
        } catch (Exception e) {
            System.err.println("[sdk-local-message] dead letter send failed: " + e.getMessage());
        }
        alarmNotifier.alarm("LOCAL_MESSAGE_DEAD", Map.of(
                "bizType", record.bizType(),
                "messageId", String.valueOf(record.id()),
                "orderId", String.valueOf(record.bizId()),
                "reason", reason));
    }
}
