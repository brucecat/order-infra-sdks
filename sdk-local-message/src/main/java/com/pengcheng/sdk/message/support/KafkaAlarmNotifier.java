package com.pengcheng.sdk.message.support;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pengcheng.sdk.message.autoconfigure.LocalMessageProperties;
import com.pengcheng.sdk.message.spi.AlarmNotifier;
import org.springframework.kafka.core.KafkaTemplate;

import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 告警通道默认实现：向专用 alarm.topic 发一条结构化 JSON 消息模拟人工告警。
 *
 * <p>不接真实告警系统（按需求）；发送失败只记日志，绝不影响主链路。</p>
 */
public class KafkaAlarmNotifier implements AlarmNotifier {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper mapper;
    private final LocalMessageProperties properties;

    public KafkaAlarmNotifier(KafkaTemplate<String, String> kafkaTemplate, ObjectMapper mapper,
                              LocalMessageProperties properties) {
        this.kafkaTemplate = kafkaTemplate;
        this.mapper = mapper;
        this.properties = properties;
    }

    @Override
    public void alarm(String alarmType, Map<String, Object> payload) {
        try {
            Map<String, Object> body = new LinkedHashMap<>(payload);
            body.put("alarmType", alarmType);
            body.put("occurredAt", LocalDateTime.now().toString());
            kafkaTemplate.send(properties.getAlarmTopic(), alarmType, mapper.writeValueAsString(body));
        } catch (Exception e) {
            // 告警失败不能影响业务，仅记录
            System.err.println("[sdk-local-message] alarm send failed: " + e.getMessage());
        }
    }
}
